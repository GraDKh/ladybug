#include "storage/unique_constraint_checker.h"

#include <algorithm>
#include <unordered_map>

#include "catalog/catalog.h"
#include "catalog/catalog_entry/constraint_catalog_entry.h"
#include "catalog/catalog_entry/rel_group_catalog_entry.h"
#include "catalog/catalog_entry/table_catalog_entry.h"
#include "common/data_chunk/data_chunk.h"
#include "common/data_chunk/data_chunk_state.h"
#include "common/exception/runtime.h"
#include "common/system_config.h"
#include "common/types/types.h"
#include "common/vector/value_vector.h"
#include "main/client_context.h"
#include "storage/buffer_manager/memory_manager.h"
#include "storage/index/art_index.h"
#include "storage/local_storage/local_node_table.h"
#include "storage/local_storage/local_rel_table.h"
#include "storage/local_storage/local_storage.h"
#include "storage/storage_manager.h"
#include "storage/storage_utils.h"
#include "storage/table/chunked_node_group.h"
#include "storage/table/column_chunk_data.h"
#include "storage/table/csr_chunked_node_group.h"
#include "storage/table/csr_node_group.h"
#include "storage/table/node_group_collection.h"
#include "storage/table/node_table.h"
#include "storage/table/rel_table.h"
#include "transaction/transaction.h"
#include <format>

using namespace lbug::catalog;
using namespace lbug::common;

namespace lbug {
namespace storage {

namespace {

[[noreturn]] void throwDuplicateError(const std::string& constraintName) {
    throw RuntimeException(
        std::format("Unique constraint {} violated: duplicate key.", constraintName));
}

bool encodeRowKey(const std::vector<ValueVector*>& vectors, sel_t pos, std::vector<uint8_t>& out) {
    out.clear();
    for (auto* vec : vectors) {
        if (!ArtKey::appendExactKeyPart(out, vec, pos)) {
            return false;
        }
    }
    return !out.empty();
}

std::vector<ValueVector*> gatherInsertKeyVectors(
    const std::vector<UniqueConstraintChecker::ResolvedPart>& parts,
    const std::string& constraintName, [[maybe_unused]] bool isRel,
    const std::vector<ValueVector*>& propertyVectors, const ValueVector* srcNodeIDVector,
    const ValueVector* dstNodeIDVector) {
    using ResolvedPart = UniqueConstraintChecker::ResolvedPart;
    std::vector<ValueVector*> keyVectors;
    keyVectors.reserve(parts.size());
    for (const auto& part : parts) {
        if (part.kind == ResolvedPart::Kind::SRC) {
            DASSERT(isRel);
            keyVectors.push_back(const_cast<ValueVector*>(srcNodeIDVector));
        } else if (part.kind == ResolvedPart::Kind::DST) {
            DASSERT(isRel);
            keyVectors.push_back(const_cast<ValueVector*>(dstNodeIDVector));
        } else {
            if (part.propertyPosition >= propertyVectors.size()) {
                throw RuntimeException(
                    std::format("Unique constraint {} internal error: insert state has {} vectors.",
                        constraintName, propertyVectors.size()));
            }
            keyVectors.push_back(propertyVectors[part.propertyPosition]);
        }
    }
    return keyVectors;
}

bool hasNullEndpoint(const ValueVector* srcNodeIDVector, const ValueVector* dstNodeIDVector) {
    if (srcNodeIDVector != nullptr) {
        DASSERT(srcNodeIDVector->state->getSelVector().getSelSize() == 1);
        if (srcNodeIDVector->isNull(srcNodeIDVector->state->getSelVector()[0])) {
            return true;
        }
    }
    if (dstNodeIDVector != nullptr) {
        DASSERT(dstNodeIDVector->state->getSelVector().getSelSize() == 1);
        if (dstNodeIDVector->isNull(dstNodeIDVector->state->getSelVector()[0])) {
            return true;
        }
    }
    return false;
}

void scanNodeGroupsIntoArt(transaction::Transaction* transaction, NodeTable* table,
    node_group_idx_t numGroups, const std::function<NodeGroup*(node_group_idx_t)>& getGroup,
    TableScanSource source, const std::vector<column_id_t>& columnIDs,
    const std::vector<ValueVector*>& outVectors, std::shared_ptr<DataChunkState> chunkState,
    ArtPrimaryKeyIndex& art, const std::string& constraintName, bool failOnDuplicate) {
    auto scanState = std::make_unique<NodeTableScanState>(nullptr, outVectors, chunkState);
    scanState->setToTable(transaction, table, columnIDs, {});
    scanState->source = source;
    std::vector<uint8_t> keyBuf;
    keyBuf.reserve(columnIDs.size() * 8);
    for (node_group_idx_t groupIdx = 0; groupIdx < numGroups; groupIdx++) {
        auto* group = getGroup(groupIdx);
        if (group == nullptr || group->getNumChunkedGroups() == 0) {
            continue;
        }
        scanState->nodeGroup = group;
        scanState->nodeGroupIdx = groupIdx;
        group->initializeScanState(transaction, *scanState);
        while (true) {
            const auto res = group->scan(transaction, *scanState);
            if (res == NODE_GROUP_SCAN_EMPTY_RESULT) {
                break;
            }
            const auto& sel = chunkState->getSelVector();
            for (auto s = 0u; s < sel.getSelSize(); s++) {
                const auto pos = sel[s];
                if (!encodeRowKey(outVectors, pos, keyBuf)) {
                    continue;
                }
                if (!art.insertUniqueKey(keyBuf) && failOnDuplicate) {
                    throwDuplicateError(constraintName);
                }
            }
        }
    }
}

void scanNodeTableIntoArt(transaction::Transaction* transaction, NodeTable* table,
    const std::vector<UniqueConstraintChecker::ResolvedPart>& parts, MemoryManager* mm,
    ArtPrimaryKeyIndex& art, const std::string& constraintName, bool includeUncommitted,
    bool failOnDuplicate) {
    std::vector<column_id_t> columnIDs;
    std::vector<LogicalType> columnTypes;
    columnIDs.reserve(parts.size());
    columnTypes.reserve(parts.size());
    for (const auto& part : parts) {
        DASSERT(part.kind == UniqueConstraintChecker::ResolvedPart::Kind::PROPERTY);
        columnIDs.push_back(part.scanColumnID);
        columnTypes.push_back(table->getColumn(part.scanColumnID).getDataType().copy());
    }
    auto chunk = Table::constructDataChunk(mm, std::move(columnTypes));
    std::vector<ValueVector*> outVectors;
    outVectors.reserve(chunk.valueVectors.size());
    for (auto& vec : chunk.valueVectors) {
        outVectors.push_back(vec.get());
    }
    scanNodeGroupsIntoArt(
        transaction, table, table->getNumNodeGroups(),
        [&](node_group_idx_t idx) { return table->getNodeGroup(idx); }, TableScanSource::COMMITTED,
        columnIDs, outVectors, chunk.state, art, constraintName, failOnDuplicate);
    if (!includeUncommitted || transaction->getLocalStorage() == nullptr) {
        return;
    }
    if (auto* localTable = transaction->getLocalStorage()->getLocalTable(*table)) {
        auto& localNodeTable = localTable->cast<LocalNodeTable>();
        auto& localGroups = localNodeTable.getNodeGroups();
        // LocalNodeTable stores columns positionally; map each storage columnID to its local idx.
        const auto& localColMap = localNodeTable.getColumnIDs();
        std::vector<column_id_t> localColumnIDs;
        localColumnIDs.reserve(columnIDs.size());
        for (const auto colID : columnIDs) {
            const auto it = std::find(localColMap.begin(), localColMap.end(), colID);
            if (it == localColMap.end()) {
                return;
            }
            localColumnIDs.push_back(
                static_cast<column_id_t>(std::distance(localColMap.begin(), it)));
        }
        scanNodeGroupsIntoArt(
            transaction, table, localGroups.getNumNodeGroups(),
            [&](node_group_idx_t idx) { return localGroups.getNodeGroup(idx); },
            TableScanSource::UNCOMMITTED, localColumnIDs, outVectors, chunk.state, art,
            constraintName, failOnDuplicate);
    }
}

void scanRelPairIntoArt(main::ClientContext* context, transaction::Transaction* transaction,
    RelTable* pairTable, const std::vector<UniqueConstraintChecker::ResolvedPart>& parts,
    ArtPrimaryKeyIndex& art, const std::string& constraintName, bool includeUncommitted,
    bool failOnDuplicate) {
    using ResolvedPart = UniqueConstraintChecker::ResolvedPart;
    auto mm = MemoryManager::Get(*context);
    auto storageManager = StorageManager::Get(*context);
    auto* groupEntry = Catalog::Get(*context)
                           ->getTableCatalogEntry(transaction, pairTable->getRelGroupID())
                           ->ptrCast<RelGroupCatalogEntry>();
    const auto& storedDirections = groupEntry->getRelDataDirections();
    const auto scanDirection = std::find(storedDirections.begin(), storedDirections.end(),
                                   RelDataDirection::FWD) != storedDirections.end() ?
                                   RelDataDirection::FWD :
                                   RelDataDirection::BWD;
    const auto boundIsSrc = scanDirection == RelDataDirection::FWD;
    const auto boundTableID =
        boundIsSrc ? pairTable->getFromNodeTableID() : pairTable->getToNodeTableID();
    auto* boundNodeTable = storageManager->getTable(boundTableID)->ptrCast<NodeTable>();

    std::vector<column_id_t> scanColumnIDs;
    std::vector<int64_t> scanIdx;
    scanIdx.reserve(parts.size());
    for (const auto& part : parts) {
        if (part.kind == ResolvedPart::Kind::SRC) {
            scanIdx.push_back(-1);
            continue;
        }
        scanIdx.push_back(static_cast<int64_t>(scanColumnIDs.size()));
        scanColumnIDs.push_back(part.scanColumnID);
    }
    std::vector<LogicalType> columnTypes;
    columnTypes.reserve(scanColumnIDs.size());
    for (auto columnID : scanColumnIDs) {
        columnTypes.push_back(pairTable->getColumn(columnID, scanDirection)->getDataType().copy());
    }
    auto chunk = Table::constructDataChunk(mm, std::move(columnTypes));
    std::vector<ValueVector*> outVectors;
    outVectors.reserve(chunk.valueVectors.size());
    for (auto& vec : chunk.valueVectors) {
        outVectors.push_back(vec.get());
    }
    auto boundState = std::make_shared<DataChunkState>();
    auto boundVector = std::make_unique<ValueVector>(LogicalType::INTERNAL_ID(), mm, boundState);
    auto outState = chunk.state;
    auto scanState =
        std::make_unique<RelTableScanState>(*mm, boundVector.get(), outVectors, outState);
    scanState->setToTable(transaction, pairTable, scanColumnIDs, {}, scanDirection);
    if (!includeUncommitted) {
        scanState->localTableScanState.reset();
    }
    scanState->packedMultiParentScan = true;
    const auto numBoundNodes = boundNodeTable->getNumTotalRows(transaction);
    auto nextOffset = 0u;
    std::vector<uint8_t> keyBuf;
    keyBuf.reserve(parts.size() * 8);

    auto emitRowKey = [&](sel_t pos, offset_t parentOffset) {
        keyBuf.clear();
        for (auto j = 0u; j < parts.size(); j++) {
            if (parts[j].kind == ResolvedPart::Kind::SRC) {
                ArtKey::appendNodeIDKeyPart(keyBuf, nodeID_t{parentOffset, boundTableID});
                continue;
            }
            if (!ArtKey::appendExactKeyPart(keyBuf, outVectors[scanIdx[j]], pos)) {
                return;
            }
        }
        if (keyBuf.empty()) {
            return;
        }
        if (!art.insertUniqueKey(keyBuf) && failOnDuplicate) {
            throwDuplicateError(constraintName);
        }
    };

    while (nextOffset < numBoundNodes) {
        const auto batchSize =
            std::min<row_idx_t>(DEFAULT_VECTOR_CAPACITY, numBoundNodes - nextOffset);
        boundVector->state->setToUnflat();
        boundVector->state->getSelVectorUnsafe().setToUnfiltered(batchSize);
        for (auto i = 0u; i < batchSize; i++) {
            boundVector->setValue<nodeID_t>(i, nodeID_t{nextOffset + i, boundTableID});
        }
        nextOffset += batchSize;
        pairTable->initScanState(transaction, *scanState);
        while (pairTable->scan(transaction, *scanState)) {
            const auto& sel = scanState->outState->getSelVector();
            const auto& boundSel = boundVector->state->getSelVector();
            const auto boundSelSize = boundSel.getSelSize();
            if (boundSelSize > 1) {
                const auto& childOffsets = scanState->packedChildOffsets;
                DASSERT(childOffsets.size() == size_t(boundSelSize) + 1);
                for (auto p = 0u; p < static_cast<uint32_t>(boundSelSize); ++p) {
                    const auto parentOffset = boundVector->readNodeOffset(boundSel[p]);
                    for (auto r = childOffsets[p]; r < childOffsets[p + 1]; ++r) {
                        emitRowKey(sel[r], parentOffset);
                    }
                }
            } else {
                const auto parentOffset = boundVector->readNodeOffset(boundSel[0]);
                for (auto s = 0u; s < sel.getSelSize(); s++) {
                    emitRowKey(sel[s], parentOffset);
                }
            }
        }
        scanState->restoreBoundNodeBatch();
        scanState->releaseScanPin();
    }
}

} // namespace

void RelDetachDeleteConstraintHelper::init(main::ClientContext* clientContext, RelTable* relTable,
    RelDataDirection direction, std::shared_ptr<DataChunkState> outChunkState) {
    specs.clear();
    extraColumnIDs.clear();
    extraVectors.clear();
    if (clientContext == nullptr) {
        return;
    }
    auto* transaction = transaction::Transaction::Get(*clientContext);
    if (transaction == nullptr || transaction->getLocalStorage() == nullptr) {
        return;
    }
    auto* catalog = Catalog::Get(*clientContext);
    const auto groupID = relTable->getRelGroupID();
    auto constraints = catalog->getConstraintEntries(transaction, groupID);
    if (constraints.empty()) {
        return;
    }
    context = clientContext;
    storageManager = StorageManager::Get(*clientContext);
    auto* mm = MemoryManager::Get(*clientContext);
    auto* groupEntry = catalog->getTableCatalogEntry(transaction, groupID);

    std::unordered_map<column_id_t, int64_t> colToExtraIdx;
    for (auto* constraint : constraints) {
        UniqueConstraintChecker::getOrBuildConstraintIndex(clientContext, constraint);
        ConstraintSpec spec;
        spec.constraintName = constraint->getConstraintName();
        spec.parts = UniqueConstraintChecker::resolveParts(groupEntry, constraint);
        spec.extraVectorIdx.reserve(spec.parts.size());
        for (const auto& part : spec.parts) {
            if (part.kind != UniqueConstraintChecker::ResolvedPart::Kind::PROPERTY) {
                spec.extraVectorIdx.push_back(-1);
                continue;
            }
            auto [it, inserted] = colToExtraIdx.emplace(part.scanColumnID,
                static_cast<int64_t>(extraColumnIDs.size()));
            if (inserted) {
                extraColumnIDs.push_back(part.scanColumnID);
                auto colType =
                    relTable->getColumn(part.scanColumnID, direction)->getDataType().copy();
                extraVectors.push_back(
                    std::make_unique<ValueVector>(std::move(colType), mm, outChunkState));
            }
            spec.extraVectorIdx.push_back(it->second);
        }
        specs.push_back(std::move(spec));
    }
}

void RelDetachDeleteConstraintHelper::appendScanColumnsAndVectors(
    std::vector<column_id_t>& columnIDs, std::vector<ValueVector*>& outVectors) const {
    for (auto i = 0u; i < extraColumnIDs.size(); ++i) {
        columnIDs.push_back(extraColumnIDs[i]);
        outVectors.push_back(extraVectors[i].get());
    }
}

void RelDetachDeleteConstraintHelper::recordDeletedEdge(const ValueVector& boundNodeIDVector,
    const ValueVector& nbrNodeIDVector, sel_t edgePos, RelDataDirection direction) const {
    if (specs.empty() || context == nullptr) {
        return;
    }
    auto* transaction = transaction::Transaction::Get(*context);
    if (transaction == nullptr || transaction->getLocalStorage() == nullptr) {
        return;
    }
    auto* localStorage = transaction->getLocalStorage();
    const auto boundPos = boundNodeIDVector.state->getSelVector()[0];
    if (boundNodeIDVector.isNull(boundPos) || nbrNodeIDVector.isNull(edgePos)) {
        return;
    }
    const auto boundID = boundNodeIDVector.getValue<nodeID_t>(boundPos);
    const auto nbrID = nbrNodeIDVector.getValue<nodeID_t>(edgePos);
    const auto srcID = direction == RelDataDirection::FWD ? boundID : nbrID;
    const auto dstID = direction == RelDataDirection::FWD ? nbrID : boundID;

    std::vector<uint8_t> keyBuf;
    for (const auto& spec : specs) {
        keyBuf.clear();
        bool hasNull = false;
        for (auto j = 0u; j < spec.parts.size(); ++j) {
            const auto& part = spec.parts[j];
            if (part.kind == UniqueConstraintChecker::ResolvedPart::Kind::SRC) {
                ArtKey::appendNodeIDKeyPart(keyBuf, srcID);
            } else if (part.kind == UniqueConstraintChecker::ResolvedPart::Kind::DST) {
                ArtKey::appendNodeIDKeyPart(keyBuf, dstID);
            } else {
                if (!ArtKey::appendExactKeyPart(keyBuf, extraVectors[spec.extraVectorIdx[j]].get(),
                        edgePos)) {
                    hasNull = true;
                    break;
                }
            }
        }
        if (!hasNull && !keyBuf.empty()) {
            localStorage->recordConstraintDelete(storageManager, spec.constraintName, keyBuf);
        }
    }
}

std::vector<UniqueConstraintChecker::ResolvedPart> UniqueConstraintChecker::resolveParts(
    TableCatalogEntry* tableEntry, const std::vector<property_id_t>& propertyIDs) {
    std::vector<ResolvedPart> parts;
    const auto properties = tableEntry->getProperties();
    for (auto propertyID : propertyIDs) {
        if (propertyID == ConstraintCatalogEntry::SRC_ENDPOINT_ID) {
            parts.push_back(
                ResolvedPart{ResolvedPart::Kind::SRC, INVALID_COLUMN_ID, INVALID_COLUMN_ID});
            continue;
        }
        if (propertyID == ConstraintCatalogEntry::DST_ENDPOINT_ID) {
            parts.push_back(
                ResolvedPart{ResolvedPart::Kind::DST, NBR_ID_COLUMN_ID, INVALID_COLUMN_ID});
            continue;
        }
        uint32_t position = INVALID_COLUMN_ID;
        for (auto i = 0u; i < properties.size(); i++) {
            if (tableEntry->getPropertyID(properties[i].getName()) == propertyID) {
                position = i;
                break;
            }
        }
        if (position == INVALID_COLUMN_ID) {
            throw RuntimeException(std::format(
                "Unique constraint internal error: property ID {} not found in table {}.",
                propertyID, tableEntry->getName()));
        }
        const auto columnID = tableEntry->getColumnID(properties[position].getName());
        parts.push_back(ResolvedPart{ResolvedPart::Kind::PROPERTY, columnID, position});
    }
    return parts;
}

std::vector<UniqueConstraintChecker::ResolvedPart> UniqueConstraintChecker::resolveParts(
    TableCatalogEntry* tableEntry, const ConstraintCatalogEntry* constraint) {
    return resolveParts(tableEntry, constraint->getPropertyIDs());
}

std::unique_ptr<ArtPrimaryKeyIndex> UniqueConstraintChecker::buildConstraintIndex(
    main::ClientContext* context, TableCatalogEntry* tableEntry,
    const std::vector<ResolvedPart>& parts, const std::string& constraintName,
    bool includeUncommitted, bool failOnDuplicate) {
    auto art =
        ArtPrimaryKeyIndex::createUniqueConstraintIndex(constraintName, tableEntry->getTableID());
    if (parts.empty()) {
        return art;
    }
    auto* transaction = transaction::Transaction::Get(*context);
    auto* mm = MemoryManager::Get(*context);
    auto* storageManager = StorageManager::Get(*context);
    if (tableEntry->getTableType() == TableType::NODE) {
        auto* nodeTable = storageManager->getTable(tableEntry->getTableID())->ptrCast<NodeTable>();
        scanNodeTableIntoArt(transaction, nodeTable, parts, mm, *art, constraintName,
            includeUncommitted, failOnDuplicate);
        return art;
    }
    auto& relGroupEntry = tableEntry->constCast<RelGroupCatalogEntry>();
    for (const auto& pairInfo : relGroupEntry.getRelEntryInfos()) {
        auto* pairTable = storageManager->getTable(pairInfo.oid)->ptrCast<RelTable>();
        scanRelPairIntoArt(context, transaction, pairTable, parts, *art, constraintName,
            includeUncommitted, failOnDuplicate);
    }
    return art;
}

ArtPrimaryKeyIndex* UniqueConstraintChecker::getOrBuildConstraintIndex(main::ClientContext* context,
    const ConstraintCatalogEntry* constraint) {
    auto* storageManager = StorageManager::Get(*context);
    if (auto* existing = storageManager->getConstraintIndex(constraint->getConstraintName())) {
        return existing;
    }
    auto* transaction = transaction::Transaction::Get(*context);
    auto* tableEntry =
        Catalog::Get(*context)->getTableCatalogEntry(transaction, constraint->getTableID());
    const auto parts = resolveParts(tableEntry, constraint);
    // Lazily rebuild from committed rows only (for databases upgraded from storage version 52/53).
    auto built = buildConstraintIndex(context, tableEntry, parts, constraint->getConstraintName(),
        false /* includeUncommitted */, false /* failOnDuplicate */);
    built->markDirty();
    storageManager->addConstraintIndex(constraint->getConstraintName(), std::move(built));
    return storageManager->getConstraintIndex(constraint->getConstraintName());
}

void UniqueConstraintChecker::rebuildTableConstraintIndexes(main::ClientContext* context,
    TableCatalogEntry* tableEntry, bool registerUndo) {
    auto* transaction = transaction::Transaction::Get(*context);
    auto* catalog = Catalog::Get(*context);
    auto constraints = catalog->getConstraintEntries(transaction, tableEntry->getTableID());
    if (constraints.empty()) {
        return;
    }
    auto* storageManager = StorageManager::Get(*context);
    auto* localStorage = transaction->getLocalStorage();
    for (auto* constraint : constraints) {
        const auto parts = resolveParts(tableEntry, constraint);
        auto rebuilt =
            buildConstraintIndex(context, tableEntry, parts, constraint->getConstraintName(),
                true /* includeUncommitted */, false /* failOnDuplicate */);
        if (registerUndo && localStorage != nullptr) {
            localStorage->replaceConstraintIndex(storageManager, constraint->getConstraintName(),
                std::move(rebuilt));
        } else {
            storageManager->addConstraintIndex(constraint->getConstraintName(), std::move(rebuilt));
        }
    }
}

void UniqueConstraintChecker::checkInsert(main::ClientContext* context, Table* table,
    const std::vector<ValueVector*>& propertyVectors, const ValueVector* srcNodeIDVector,
    const ValueVector* dstNodeIDVector) {
    if (context == nullptr) {
        return;
    }
    auto* transaction = transaction::Transaction::Get(*context);
    if (transaction == nullptr || transaction->isRecovery()) {
        return;
    }
    auto* catalog = Catalog::Get(*context);
    const bool isRel = table->getTableType() == TableType::REL;
    const auto targetTableID =
        isRel ? table->ptrCast<RelTable>()->getRelGroupID() : table->getTableID();
    auto constraints = catalog->getConstraintEntries(transaction, targetTableID);
    if (constraints.empty()) {
        return;
    }
    if (isRel && hasNullEndpoint(srcNodeIDVector, dstNodeIDVector)) {
        return;
    }
    auto* tableEntry = catalog->getTableCatalogEntry(transaction, targetTableID);
    auto* storageManager = StorageManager::Get(*context);
    auto* localStorage = transaction->getLocalStorage();
    for (auto* constraint : constraints) {
        const auto parts = resolveParts(tableEntry, constraint);
        auto keyVectors = gatherInsertKeyVectors(parts, constraint->getConstraintName(), isRel,
            propertyVectors, srcNodeIDVector, dstNodeIDVector);
        const auto key = ArtKey::encodeCompositeSelected(keyVectors);
        if (!key.has_value()) {
            continue;
        }
        auto* committedArt = getOrBuildConstraintIndex(context, constraint);
        bool deletedInTxn = false;
        if (localStorage != nullptr && localStorage->constraintKeyExistsInDelta(storageManager,
                                           constraint->getConstraintName(), *key, deletedInTxn)) {
            throwDuplicateError(constraint->getConstraintName());
        }
        if (!deletedInTxn && committedArt->containsKey(*key)) {
            throwDuplicateError(constraint->getConstraintName());
        }
    }
}

void UniqueConstraintChecker::recordInsert(main::ClientContext* context, Table* table,
    const std::vector<ValueVector*>& propertyVectors, const ValueVector* srcNodeIDVector,
    const ValueVector* dstNodeIDVector) {
    if (context == nullptr) {
        return;
    }
    auto* transaction = transaction::Transaction::Get(*context);
    if (transaction == nullptr || transaction->getLocalStorage() == nullptr) {
        return;
    }
    auto* catalog = Catalog::Get(*context);
    const bool isRel = table->getTableType() == TableType::REL;
    const auto targetTableID =
        isRel ? table->ptrCast<RelTable>()->getRelGroupID() : table->getTableID();
    auto constraints = catalog->getConstraintEntries(transaction, targetTableID);
    if (constraints.empty()) {
        return;
    }
    if (isRel && hasNullEndpoint(srcNodeIDVector, dstNodeIDVector)) {
        return;
    }
    auto* tableEntry = catalog->getTableCatalogEntry(transaction, targetTableID);
    auto* storageManager = StorageManager::Get(*context);
    auto* localStorage = transaction->getLocalStorage();
    for (auto* constraint : constraints) {
        const auto parts = resolveParts(tableEntry, constraint);
        auto keyVectors = gatherInsertKeyVectors(parts, constraint->getConstraintName(), isRel,
            propertyVectors, srcNodeIDVector, dstNodeIDVector);
        const auto key = ArtKey::encodeCompositeSelected(keyVectors);
        if (!key.has_value()) {
            continue;
        }
        getOrBuildConstraintIndex(context, constraint);
        localStorage->recordConstraintInsert(storageManager, constraint->getConstraintName(), *key);
    }
}

UniqueConstraintChecker::PendingDeleteKeys UniqueConstraintChecker::prepareNodeDelete(
    main::ClientContext* context, NodeTable* table, offset_t nodeOffset) {
    PendingDeleteKeys result;
    if (context == nullptr) {
        return result;
    }
    auto* transaction = transaction::Transaction::Get(*context);
    if (transaction == nullptr || transaction->getLocalStorage() == nullptr) {
        return result;
    }
    auto* catalog = Catalog::Get(*context);
    const auto tableID = table->getTableID();
    auto constraints = catalog->getConstraintEntries(transaction, tableID);
    if (constraints.empty()) {
        return result;
    }
    auto* tableEntry = catalog->getTableCatalogEntry(transaction, tableID);
    auto* mm = MemoryManager::Get(*context);
    result.storageManager = StorageManager::Get(*context);

    // Collect unique storage columns needed across all constraints on this node table.
    std::vector<column_id_t> uniqueColIDs;
    std::unordered_map<column_id_t, idx_t> colToIdx;
    std::vector<std::pair<std::string, std::vector<idx_t>>> constraintPartIndices;
    constraintPartIndices.reserve(constraints.size());
    for (auto* constraint : constraints) {
        getOrBuildConstraintIndex(context, constraint);
        const auto parts = resolveParts(tableEntry, constraint);
        std::vector<idx_t> partIndices;
        partIndices.reserve(parts.size());
        for (const auto& part : parts) {
            DASSERT(part.kind == ResolvedPart::Kind::PROPERTY);
            auto [it, inserted] = colToIdx.emplace(part.scanColumnID, uniqueColIDs.size());
            if (inserted) {
                uniqueColIDs.push_back(part.scanColumnID);
            }
            partIndices.push_back(it->second);
        }
        constraintPartIndices.emplace_back(constraint->getConstraintName(), std::move(partIndices));
    }

    std::vector<LogicalType> colTypes;
    colTypes.reserve(uniqueColIDs.size());
    for (auto colID : uniqueColIDs) {
        colTypes.push_back(table->getColumn(colID).getDataType().copy());
    }
    auto chunk = Table::constructDataChunk(mm, std::move(colTypes));
    chunk.state->setToFlat();
    chunk.state->getSelVectorUnsafe().setToUnfiltered(1);
    std::vector<ValueVector*> outVectors;
    outVectors.reserve(chunk.valueVectors.size());
    for (auto& vec : chunk.valueVectors) {
        outVectors.push_back(vec.get());
    }

    auto nodeIDVec = std::make_unique<ValueVector>(LogicalType::INTERNAL_ID(), mm, chunk.state);
    nodeIDVec->setValue<nodeID_t>(0, nodeID_t{nodeOffset, tableID});

    // Determine whether the node lives in LocalNodeTable (positional columns) or committed storage.
    std::vector<column_id_t> lookupColIDs = uniqueColIDs;
    if (transaction->isUnCommitted(*table, nodeOffset)) {
        auto* localTable = transaction->getLocalStorage()->getLocalTable(*table);
        if (localTable == nullptr) {
            return result;
        }
        const auto& localColMap = localTable->cast<LocalNodeTable>().getColumnIDs();
        for (auto& colID : lookupColIDs) {
            const auto it = std::find(localColMap.begin(), localColMap.end(), colID);
            if (it == localColMap.end()) {
                return result;
            }
            colID = static_cast<column_id_t>(std::distance(localColMap.begin(), it));
        }
    }

    auto scanState = std::make_unique<NodeTableScanState>(nodeIDVec.get(), outVectors, chunk.state);
    scanState->setToTable(transaction, table, lookupColIDs, {});
    table->initScanState(transaction, *scanState, tableID, nodeOffset);
    if (!table->lookup<true>(transaction, *scanState)) {
        return result;
    }

    for (const auto& [name, indices] : constraintPartIndices) {
        std::vector<uint8_t> keyBuf;
        bool hasNull = false;
        for (auto idx : indices) {
            if (!ArtKey::appendExactKeyPart(keyBuf, outVectors[idx], 0)) {
                hasNull = true;
                break;
            }
        }
        if (!hasNull && !keyBuf.empty()) {
            result.entries.push_back(PendingDeleteKeys::Entry{name, std::move(keyBuf)});
        }
    }
    return result;
}

UniqueConstraintChecker::PendingDeleteKeys UniqueConstraintChecker::prepareRelDelete(
    main::ClientContext* context, RelTable* relTable, const ValueVector& srcNodeIDVector,
    const ValueVector& dstNodeIDVector, const ValueVector& relIDVector) {
    PendingDeleteKeys result;
    if (context == nullptr) {
        return result;
    }
    auto* transaction = transaction::Transaction::Get(*context);
    if (transaction == nullptr || transaction->getLocalStorage() == nullptr) {
        return result;
    }
    auto* catalog = Catalog::Get(*context);
    const auto groupID = relTable->getRelGroupID();
    auto constraints = catalog->getConstraintEntries(transaction, groupID);
    if (constraints.empty()) {
        return result;
    }
    const auto srcPos = srcNodeIDVector.state->getSelVector()[0];
    const auto dstPos = dstNodeIDVector.state->getSelVector()[0];
    const auto relIDPos = relIDVector.state->getSelVector()[0];
    if (srcNodeIDVector.isNull(srcPos) || dstNodeIDVector.isNull(dstPos) ||
        relIDVector.isNull(relIDPos)) {
        return result;
    }
    const auto srcID = srcNodeIDVector.getValue<nodeID_t>(srcPos);
    const auto dstID = dstNodeIDVector.getValue<nodeID_t>(dstPos);
    const auto relOffset = relIDVector.readNodeOffset(relIDPos);

    auto* groupEntry = catalog->getTableCatalogEntry(transaction, groupID);
    auto* mm = MemoryManager::Get(*context);
    result.storageManager = StorageManager::Get(*context);

    // Collect unique property columns needed across all constraints on this rel group.
    std::vector<column_id_t> uniquePropCols;
    std::vector<uint32_t> uniquePropPositions;
    std::unordered_map<column_id_t, idx_t> colToIdx;
    struct Spec {
        std::string name;
        std::vector<ResolvedPart> parts;
        std::vector<int64_t> propIdx;
    };
    std::vector<Spec> specs;
    specs.reserve(constraints.size());
    for (auto* constraint : constraints) {
        getOrBuildConstraintIndex(context, constraint);
        Spec spec;
        spec.name = constraint->getConstraintName();
        spec.parts = resolveParts(groupEntry, constraint);
        spec.propIdx.reserve(spec.parts.size());
        for (const auto& part : spec.parts) {
            if (part.kind != ResolvedPart::Kind::PROPERTY) {
                spec.propIdx.push_back(-1);
                continue;
            }
            auto [it, inserted] = colToIdx.emplace(part.scanColumnID, uniquePropCols.size());
            if (inserted) {
                uniquePropCols.push_back(part.scanColumnID);
                uniquePropPositions.push_back(part.propertyPosition);
            }
            spec.propIdx.push_back(static_cast<int64_t>(it->second));
        }
        specs.push_back(std::move(spec));
    }

    auto emitFromVectors = [&](const std::vector<ValueVector*>& propVectors, sel_t rowPos) {
        for (const auto& spec : specs) {
            std::vector<uint8_t> keyBuf;
            bool hasNull = false;
            for (auto j = 0u; j < spec.parts.size(); ++j) {
                const auto& part = spec.parts[j];
                if (part.kind == ResolvedPart::Kind::SRC) {
                    ArtKey::appendNodeIDKeyPart(keyBuf, srcID);
                } else if (part.kind == ResolvedPart::Kind::DST) {
                    ArtKey::appendNodeIDKeyPart(keyBuf, dstID);
                } else {
                    if (!ArtKey::appendExactKeyPart(keyBuf, propVectors[spec.propIdx[j]], rowPos)) {
                        hasNull = true;
                        break;
                    }
                }
            }
            if (!hasNull && !keyBuf.empty()) {
                result.entries.push_back(PendingDeleteKeys::Entry{spec.name, std::move(keyBuf)});
            }
        }
    };

    if (uniquePropCols.empty()) {
        // Endpoint-only constraints need no storage lookup at all!
        emitFromVectors({}, 0);
        return result;
    }

    if (relOffset >= StorageConstants::MAX_NUM_ROWS_IN_TABLE) {
        auto* localTable = transaction->getLocalStorage()->getLocalTable(*relTable);
        if (localTable == nullptr) {
            return result;
        }
        auto& localRelTable = localTable->cast<LocalRelTable>();
        const auto localRow =
            static_cast<row_idx_t>(relOffset - StorageConstants::MAX_NUM_ROWS_IN_TABLE);
        auto& localNodeGroup = localRelTable.getLocalNodeGroup();
        if (localRow >= localNodeGroup.getNumRows()) {
            return result;
        }
        std::vector<LogicalType> propTypes;
        std::vector<column_id_t> localColIDs;
        propTypes.reserve(uniquePropCols.size());
        localColIDs.reserve(uniquePropCols.size());
        for (auto i = 0u; i < uniquePropCols.size(); ++i) {
            propTypes.push_back(relTable->getColumn(uniquePropCols[i], RelDataDirection::FWD)
                                    ->getDataType()
                                    .copy());
            // LocalRelTable layout: [src (0), dst (1), prop_0 (2), prop_1 (3), ...]
            localColIDs.push_back(
                static_cast<column_id_t>(LOCAL_REL_ID_COLUMN_ID + uniquePropPositions[i]));
        }
        auto chunk = Table::constructDataChunk(mm, std::move(propTypes));
        chunk.state->setToFlat();
        chunk.state->getSelVectorUnsafe().setToUnfiltered(1);
        std::vector<ValueVector*> propVectors;
        propVectors.reserve(chunk.valueVectors.size());
        for (auto& vec : chunk.valueVectors) {
            propVectors.push_back(vec.get());
        }
        TableScanState localLookupState{nullptr, propVectors, chunk.state};
        localLookupState.columnIDs = std::move(localColIDs);
        localLookupState.nodeGroupScanState =
            std::make_unique<NodeGroupScanState>(localLookupState.columnIDs.size());
        localLookupState.rowIdxVector->setValue<row_idx_t>(0, localRow);
        if (localNodeGroup.lookup(&transaction::DUMMY_TRANSACTION, localLookupState)) {
            emitFromVectors(propVectors, 0);
        }
        return result;
    }

    // Committed rel: scan the single bound src node's FWD CSR list to read the matched row.
    const auto boundNodeGroupIdx = StorageUtils::getNodeGroupIdx(srcID.offset);
    auto* fwdData = relTable->getDirectedTableData(RelDataDirection::FWD);
    if (boundNodeGroupIdx >= fwdData->getNumNodeGroups()) {
        return result;
    }
    auto* csrGroup = fwdData->getNodeGroup(boundNodeGroupIdx);
    if (csrGroup == nullptr) {
        return result;
    }
    std::vector<column_id_t> scanColIDs;
    scanColIDs.reserve(1 + uniquePropCols.size());
    scanColIDs.push_back(REL_ID_COLUMN_ID);
    std::vector<LogicalType> scanTypes;
    scanTypes.reserve(1 + uniquePropCols.size());
    scanTypes.push_back(LogicalType::INTERNAL_ID());
    for (auto colID : uniquePropCols) {
        scanColIDs.push_back(colID);
        scanTypes.push_back(
            relTable->getColumn(colID, RelDataDirection::FWD)->getDataType().copy());
    }
    auto chunk = Table::constructDataChunk(mm, std::move(scanTypes));
    std::vector<ValueVector*> outVectors;
    outVectors.reserve(chunk.valueVectors.size());
    for (auto& vec : chunk.valueVectors) {
        outVectors.push_back(vec.get());
    }
    auto boundState = std::make_shared<DataChunkState>();
    boundState->setToFlat();
    boundState->getSelVectorUnsafe().setToUnfiltered(1);
    auto boundVec = std::make_unique<ValueVector>(LogicalType::INTERNAL_ID(), mm, boundState);
    boundVec->setValue<nodeID_t>(0, srcID);

    auto scanState = std::make_unique<RelTableScanState>(*mm, boundVec.get(), outVectors,
        chunk.state, true /* randomLookup */);
    scanState->setToTable(transaction, relTable, scanColIDs, {}, RelDataDirection::FWD);
    scanState->initState(transaction, csrGroup);
    auto* scannedRelIDVec = outVectors[0];
    std::vector<ValueVector*> propVectors(outVectors.begin() + 1, outVectors.end());
    while (true) {
        const auto scanRes = scanState->nodeGroup->scan(transaction, *scanState);
        if (scanRes == NODE_GROUP_SCAN_EMPTY_RESULT) {
            break;
        }
        const auto& sel = scanState->outState->getSelVector();
        for (auto i = 0u; i < sel.getSelSize(); ++i) {
            const auto pos = sel[i];
            if (scannedRelIDVec->getValue<internalID_t>(pos).offset == relOffset) {
                emitFromVectors(propVectors, pos);
                scanState->releaseScanPin();
                return result;
            }
        }
    }
    scanState->releaseScanPin();
    return result;
}

void UniqueConstraintChecker::commitPreparedDelete(main::ClientContext* context,
    PendingDeleteKeys&& pending) {
    if (pending.empty() || context == nullptr) {
        return;
    }
    auto* transaction = transaction::Transaction::Get(*context);
    if (transaction == nullptr || transaction->getLocalStorage() == nullptr) {
        return;
    }
    auto* localStorage = transaction->getLocalStorage();
    for (const auto& entry : pending.entries) {
        localStorage->recordConstraintDelete(pending.storageManager, entry.constraintName,
            entry.key);
    }
}

void UniqueConstraintChecker::checkAndRecordNodeBatchInsert(main::ClientContext* context,
    NodeTable* table, const InMemChunkedNodeGroup& chunkedGroup,
    const std::vector<column_id_t>& insertColumnIDs, const std::vector<idx_t>& outputDataColumns,
    offset_t numRowsWritten) {
    if (context == nullptr || numRowsWritten == 0) {
        return;
    }
    auto* transaction = transaction::Transaction::Get(*context);
    if (transaction == nullptr || transaction->getLocalStorage() == nullptr) {
        return;
    }
    auto* catalog = Catalog::Get(*context);
    const auto tableID = table->getTableID();
    auto constraints = catalog->getConstraintEntries(transaction, tableID);
    if (constraints.empty()) {
        return;
    }
    auto* tableEntry = catalog->getTableCatalogEntry(transaction, tableID);
    auto* storageManager = StorageManager::Get(*context);
    auto* localStorage = transaction->getLocalStorage();
    auto* mm = MemoryManager::Get(*context);

    for (auto* constraint : constraints) {
        auto* committedArt = getOrBuildConstraintIndex(context, constraint);
        const auto parts = resolveParts(tableEntry, constraint);
        std::vector<const ColumnChunkData*> keyChunks;
        keyChunks.reserve(parts.size());
        std::vector<LogicalType> keyTypes;
        keyTypes.reserve(parts.size());
        for (const auto& part : parts) {
            DASSERT(part.kind == ResolvedPart::Kind::PROPERTY);
            const auto it =
                std::find(insertColumnIDs.begin(), insertColumnIDs.end(), part.scanColumnID);
            DASSERT(it != insertColumnIDs.end());
            const auto chunkIdx =
                outputDataColumns[static_cast<idx_t>(std::distance(insertColumnIDs.begin(), it))];
            const auto& chunkData = chunkedGroup.getColumnChunk(chunkIdx);
            keyChunks.push_back(&chunkData);
            keyTypes.push_back(chunkData.getDataType().copy());
        }
        auto dataChunk = Table::constructDataChunk(mm, std::move(keyTypes));
        std::vector<ValueVector*> keyVecs;
        keyVecs.reserve(dataChunk.valueVectors.size());
        for (auto& vec : dataChunk.valueVectors) {
            keyVecs.push_back(vec.get());
        }
        std::vector<uint8_t> keyBuf;
        keyBuf.reserve(parts.size() * 8);
        for (offset_t start = 0; start < numRowsWritten; start += DEFAULT_VECTOR_CAPACITY) {
            const auto batchSize =
                std::min<offset_t>(DEFAULT_VECTOR_CAPACITY, numRowsWritten - start);
            dataChunk.state->getSelVectorUnsafe().setToUnfiltered(batchSize);
            for (auto c = 0u; c < keyChunks.size(); ++c) {
                keyChunks[c]->scan(*keyVecs[c], start, batchSize);
            }
            for (auto i = 0u; i < batchSize; ++i) {
                if (!encodeRowKey(keyVecs, static_cast<sel_t>(i), keyBuf)) {
                    continue;
                }
                if (!localStorage->checkAndRecordConstraintKey(storageManager,
                        constraint->getConstraintName(), committedArt, keyBuf, true /* isBulk */)) {
                    throwDuplicateError(constraint->getConstraintName());
                }
            }
        }
    }
}

void UniqueConstraintChecker::checkAndRecordNodeRangeInsert(main::ClientContext* context,
    NodeTable* table, offset_t startOffset, offset_t endOffset) {
    if (context == nullptr || startOffset >= endOffset) {
        return;
    }
    auto* transaction = transaction::Transaction::Get(*context);
    if (transaction == nullptr || transaction->getLocalStorage() == nullptr) {
        return;
    }
    auto* catalog = Catalog::Get(*context);
    const auto tableID = table->getTableID();
    auto constraints = catalog->getConstraintEntries(transaction, tableID);
    if (constraints.empty()) {
        return;
    }
    auto* tableEntry = catalog->getTableCatalogEntry(transaction, tableID);
    auto* storageManager = StorageManager::Get(*context);
    auto* localStorage = transaction->getLocalStorage();
    auto* mm = MemoryManager::Get(*context);

    for (auto* constraint : constraints) {
        auto* committedArt = getOrBuildConstraintIndex(context, constraint);
        const auto parts = resolveParts(tableEntry, constraint);
        std::vector<column_id_t> colIDs;
        std::vector<LogicalType> colTypes;
        colIDs.reserve(parts.size());
        colTypes.reserve(parts.size());
        for (const auto& part : parts) {
            colIDs.push_back(part.scanColumnID);
            colTypes.push_back(table->getColumn(part.scanColumnID).getDataType().copy());
        }
        auto chunk = Table::constructDataChunk(mm, std::move(colTypes));
        std::vector<ValueVector*> outVecs;
        outVecs.reserve(chunk.valueVectors.size());
        for (auto& vec : chunk.valueVectors) {
            outVecs.push_back(vec.get());
        }
        auto scanState = std::make_unique<NodeTableScanState>(nullptr, outVecs, chunk.state);
        scanState->setToTable(transaction, table, colIDs, {});
        scanState->source = TableScanSource::COMMITTED;
        const auto firstGroup = StorageUtils::getNodeGroupIdx(startOffset);
        const auto lastGroup = StorageUtils::getNodeGroupIdx(endOffset - 1);
        std::vector<uint8_t> keyBuf;
        keyBuf.reserve(parts.size() * 8);
        for (auto groupIdx = firstGroup;
             groupIdx <= lastGroup && groupIdx < table->getNumNodeGroups(); ++groupIdx) {
            auto* group = table->getNodeGroup(groupIdx);
            if (group == nullptr || group->getNumChunkedGroups() == 0) {
                continue;
            }
            const auto groupStart = StorageUtils::getStartOffsetOfNodeGroup(groupIdx);
            const auto rangeStartInGroup = startOffset > groupStart ? startOffset - groupStart : 0;
            const auto rangeEndInGroup =
                std::min<offset_t>(group->getNumRows(), endOffset - groupStart);
            if (rangeStartInGroup >= rangeEndInGroup) {
                continue;
            }
            scanState->nodeGroup = group;
            scanState->nodeGroupIdx = groupIdx;
            group->initializeScanState(transaction, *scanState);
            for (offset_t posInGroup = rangeStartInGroup; posInGroup < rangeEndInGroup;
                 posInGroup += DEFAULT_VECTOR_CAPACITY) {
                const auto numToScan =
                    std::min<offset_t>(DEFAULT_VECTOR_CAPACITY, rangeEndInGroup - posInGroup);
                const auto scanRes = group->scan(transaction, *scanState, posInGroup, numToScan);
                if (scanRes == NODE_GROUP_SCAN_EMPTY_RESULT) {
                    continue;
                }
                const auto& sel = chunk.state->getSelVector();
                for (auto s = 0u; s < sel.getSelSize(); ++s) {
                    if (!encodeRowKey(outVecs, sel[s], keyBuf)) {
                        continue;
                    }
                    if (!localStorage->checkAndRecordConstraintKey(storageManager,
                            constraint->getConstraintName(), committedArt, keyBuf,
                            true /* isBulk */)) {
                        throwDuplicateError(constraint->getConstraintName());
                    }
                }
            }
        }
    }
}

void UniqueConstraintChecker::checkAndRecordRelBatchInsert(main::ClientContext* context,
    RelTable* relTable, const InMemChunkedCSRNodeGroup& chunkedGroup,
    const InMemChunkedCSRHeader& csrHeader, offset_t startNodeOffset, offset_t numNodes,
    const std::vector<column_id_t>& insertColumnIDs, const std::vector<idx_t>& outputDataColumns) {
    if (context == nullptr || numNodes == 0) {
        return;
    }
    auto* transaction = transaction::Transaction::Get(*context);
    if (transaction == nullptr || transaction->getLocalStorage() == nullptr) {
        return;
    }
    auto* catalog = Catalog::Get(*context);
    const auto groupID = relTable->getRelGroupID();
    auto constraints = catalog->getConstraintEntries(transaction, groupID);
    if (constraints.empty()) {
        return;
    }
    auto* groupEntry = catalog->getTableCatalogEntry(transaction, groupID);
    auto* storageManager = StorageManager::Get(*context);
    auto* localStorage = transaction->getLocalStorage();
    auto* mm = MemoryManager::Get(*context);
    const auto fromTableID = relTable->getFromNodeTableID();

    for (auto* constraint : constraints) {
        auto* committedArt = getOrBuildConstraintIndex(context, constraint);
        const auto parts = resolveParts(groupEntry, constraint);
        std::vector<const ColumnChunkData*> keyChunks;
        std::vector<LogicalType> keyTypes;
        std::vector<int64_t> partToVecIdx;
        partToVecIdx.reserve(parts.size());
        for (const auto& part : parts) {
            if (part.kind == ResolvedPart::Kind::SRC) {
                partToVecIdx.push_back(-1);
                continue;
            }
            const auto it =
                std::find(insertColumnIDs.begin(), insertColumnIDs.end(), part.scanColumnID);
            DASSERT(it != insertColumnIDs.end());
            const auto chunkIdx =
                outputDataColumns[static_cast<idx_t>(std::distance(insertColumnIDs.begin(), it))];
            const auto& chunkData = chunkedGroup.getColumnChunk(chunkIdx);
            partToVecIdx.push_back(static_cast<int64_t>(keyChunks.size()));
            keyChunks.push_back(&chunkData);
            keyTypes.push_back(chunkData.getDataType().copy());
        }
        auto dataChunk = Table::constructDataChunk(mm, std::move(keyTypes));
        std::vector<ValueVector*> keyVecs;
        keyVecs.reserve(dataChunk.valueVectors.size());
        for (auto& vec : dataChunk.valueVectors) {
            keyVecs.push_back(vec.get());
        }
        std::vector<uint8_t> keyBuf;
        keyBuf.reserve(parts.size() * 8);

        for (offset_t nodeIdx = 0; nodeIdx < numNodes; ++nodeIdx) {
            const auto len = csrHeader.getCSRLength(nodeIdx);
            if (len == 0) {
                continue;
            }
            const auto srcNodeID = nodeID_t{startNodeOffset + nodeIdx, fromTableID};
            const auto startRow = csrHeader.getStartCSROffset(nodeIdx);
            for (offset_t offsetInList = 0; offsetInList < len;
                 offsetInList += DEFAULT_VECTOR_CAPACITY) {
                const auto batchSize =
                    std::min<offset_t>(DEFAULT_VECTOR_CAPACITY, len - offsetInList);
                dataChunk.state->getSelVectorUnsafe().setToUnfiltered(batchSize);
                for (auto c = 0u; c < keyChunks.size(); ++c) {
                    keyChunks[c]->scan(*keyVecs[c], startRow + offsetInList, batchSize);
                }
                for (auto i = 0u; i < batchSize; ++i) {
                    keyBuf.clear();
                    bool hasNull = false;
                    for (auto p = 0u; p < parts.size(); ++p) {
                        if (parts[p].kind == ResolvedPart::Kind::SRC) {
                            ArtKey::appendNodeIDKeyPart(keyBuf, srcNodeID);
                        } else if (!ArtKey::appendExactKeyPart(keyBuf, keyVecs[partToVecIdx[p]],
                                       i)) {
                            hasNull = true;
                            break;
                        }
                    }
                    if (hasNull || keyBuf.empty()) {
                        continue;
                    }
                    if (!localStorage->checkAndRecordConstraintKey(storageManager,
                            constraint->getConstraintName(), committedArt, keyBuf,
                            true /* isBulk */)) {
                        throwDuplicateError(constraint->getConstraintName());
                    }
                }
            }
        }
    }
}

} // namespace storage
} // namespace lbug
