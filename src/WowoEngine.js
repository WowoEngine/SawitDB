const Pager = require('./modules/Pager');
const QueryParser = require('./modules/QueryParser');
const WAL = require('./modules/WAL');
const DBEventHandler = require("./services/event/DBEventHandler");
const DBEvent = require("./services/event/DBEvent");
const path = require('path');

// Services
const TableManager = require('./services/TableManager');
const IndexManager = require('./services/IndexManager');
const ConditionEvaluator = require('./services/logic/ConditionEvaluator');
const TransactionManager = require('./services/TransactionManager');
const ViewManager = require('./services/ViewManager');
const TriggerManager = require('./services/TriggerManager');
const ProcedureManager = require('./services/ProcedureManager');
const ReplicationManager = require('./services/ReplicationManager');
const SearchManager = require('./services/SearchManager');
const SecurityManager = require('./services/SecurityManager');

// Executors
const SelectExecutor = require('./services/executors/SelectExecutor');
const InsertExecutor = require('./services/executors/InsertExecutor');
const DeleteExecutor = require('./services/executors/DeleteExecutor');
const UpdateExecutor = require('./services/executors/UpdateExecutor');
const AggregateExecutor = require('./services/executors/AggregateExecutor');

/**
 * SawitDB implements the Logic over the Pager
 * Refactored to use modular services and executors.
 */
class SawitDB {
    constructor(filePath, options = {}) {
        this.dbPath = path.dirname(filePath);
        // WAL: Optional crash safety (backward compatible - disabled by default)
        this.wal = options.wal ? new WAL(filePath, options.wal) : null;
        this.dbevent = options.dbevent ? options.dbevent : new DBEventHandler();

        if (!this.dbevent instanceof DBEvent) {
            console.error(`dbevent is not instanceof DBEvent`);
        }

        // 1. Initialize Pager WITHOUT WAL first for recovery
        this.pager = new Pager(filePath, null);

        // 2. Recovery: Replay WAL if exists
        if (this.wal && this.wal.enabled) {
            const recovered = this.wal.recover();
            if (recovered.length > 0) {
                console.log(`[WAL] Replaying ${recovered.length} operations for crash recovery...`);
                this._replayWAL(recovered);
                this.wal.truncate(); // Clear WAL after successful replay
                console.log(`[WAL] Recovery complete. main file updated.`);
            }
        }

        // 3. Attach WAL to Pager for normal operations
        this.pager.wal = this.wal;

        this.indexes = new Map(); // Map of 'tableName.fieldName' -> BTreeIndex
        this.parser = new QueryParser();

        // CACHE: Simple LRU for Parsed Queries
        this.queryCache = new Map();
        this.queryCacheLimit = 1000;

        // Initialize Services
        this.tableManager = new TableManager(this);
        this.indexManager = new IndexManager(this);
        this.conditionEvaluator = new ConditionEvaluator();
        this.transactionManager = new TransactionManager(this);
        this.viewManager = new ViewManager(this);
        this.triggerManager = new TriggerManager(this);
        this.procedureManager = new ProcedureManager(this);
        this.replicationManager = new ReplicationManager(this);
        this.searchManager = new SearchManager(this);
        this.securityManager = new SecurityManager(this);

        // Initialize Executors
        this.selectExecutor = new SelectExecutor(this);
        this.insertExecutor = new InsertExecutor(this);
        this.deleteExecutor = new DeleteExecutor(this);
        this.updateExecutor = new UpdateExecutor(this);
        this.aggregateExecutor = new AggregateExecutor(this);

        this.executors = {
            'SELECT': this.selectExecutor,
            'INSERT': this.insertExecutor,
            'DELETE': this.deleteExecutor,
            'UPDATE': this.updateExecutor,
            'AGGREGATE': this.aggregateExecutor
        };

        // PERSISTENCE: Initialize System Tables
        this._initSystem();
    }

    _initSystem() {
        // Check if _indexes table exists, if not create it
        if (!this.tableManager.findTableEntry('_indexes')) {
            try {
                this.tableManager.createTable('_indexes', true); // true = system table
            } catch (e) {
                // Ignore if it effectively exists or concurrency issue
            }
        }

        // Load Indexes
        this.indexManager.loadIndexes();

        // Load Views
        this.viewManager.loadViews();

        // Load Triggers & Procedures
        this.triggerManager.loadTriggers();
        this.procedureManager.loadProcedures();

        // Load FTS & Security
        this.searchManager.init();
        this.securityManager.init();
    }

    close() {
        if (this.searchManager && typeof this.searchManager._doSave === 'function') {
            this.searchManager._doSave();
        }
        if (this.wal) {
            this.wal.close();
        }
        if (this.pager) {
            this.pager.close();
            this.pager = null;
        }
    }

    /**
     * Deep clone a command object for cache retrieval
     * Ensures parameters don't leak between executions
     * Faster than JSON.parse(JSON.stringify()) for simple objects
     */
    _cloneCmd(cmd) {
        if (!cmd) return null;
        const clone = { ...cmd };

        // Deep clone criteria to avoid mutation of cached templates
        if (cmd.criteria) {
            clone.criteria = this._cloneCriteria(cmd.criteria);
        }

        // Deep clone arrays (joins, cols, sort, data, updates, values)
        if (cmd.joins) {
            clone.joins = cmd.joins.map(j => ({
                ...j,
                on: j.on ? { ...j.on } : null
            }));
        }
        if (cmd.cols) clone.cols = [...cmd.cols];
        if (cmd.sort) clone.sort = { ...cmd.sort };
        if (cmd.data) clone.data = { ...cmd.data };
        if (cmd.updates) clone.updates = { ...cmd.updates };
        if (cmd.values) clone.values = { ...cmd.values };

        return clone;
    }

    /**
     * Recursive deep clone for criteria trees
     * Handles both simple conditions and compound (AND/OR) expressions
     */
    _cloneCriteria(criteria) {
        if (!criteria) return null;
        if (criteria.type === 'compound') {
            return {
                ...criteria,
                conditions: criteria.conditions.map(c => this._cloneCriteria(c))
            };
        }
        return { ...criteria };
    }

    /**
     * Replay WAL operations into the Pager
     * Used for crash recovery during startup
     */
    _replayWAL(operations) {
        if (!operations || operations.length === 0) return;

        for (const op of operations) {
            // Apply page-level updates (INSERT, UPDATE, DELETE all log page changes)
            if (op.afterImage && op.pageId !== undefined) {
                try {
                    // writePage is safe here because pager.wal is null during replay
                    this.pager.writePage(op.pageId, op.afterImage);
                } catch (e) {
                    console.error(`[WAL Recovery] Failed to apply page ${op.pageId}:`, e.message);
                }
            }
        }
        this.pager.flush(); // Ensure all replayed data hits the main disk
    }

    /**
     * Checkpoint - Flush memory to disk and truncate WAL
     * Improves performance and durability
     */
    checkpoint() {
        if (!this.pager) return;

        try {
            this.pager.flush();
            if (this.wal && this.wal.enabled) {
                this.wal.checkpoint(); // Log checkpoint marker
                this.wal.truncate();   // Safe to truncate now that main file is flushed
            }
            return "Checkpoint completed successfully.";
        } catch (e) {
            return `Checkpoint failed: ${e.message}`;
        }
    }

    query(queryString, params = {}) {
        if (!this.pager) return "Error: Database is closed.";

        const queryParams = params && typeof params === 'object' ? params : {};
        const currentUser = queryParams.user || 'admin';

        this.queryString = queryString;
        const cacheKey = queryString;

        let cmd;
        if (this.queryCache.has(cacheKey)) {
            // Retrieve template from cache and clone it
            const template = this.queryCache.get(cacheKey);
            cmd = this._cloneCmd(template);

            // Move to end (LRU)
            this.queryCache.delete(cacheKey);
            this.queryCache.set(cacheKey, template);
        } else {
            const templateCmd = this.parser.parse(queryString);
            if (templateCmd.type === 'ERROR') return `Error: ${templateCmd.message}`;

            // Store template in cache
            this.queryCache.set(cacheKey, templateCmd);
            if (this.queryCache.size > this.queryCacheLimit) {
                const firstKey = this.queryCache.keys().next().value;
                this.queryCache.delete(firstKey);
            }

            cmd = this._cloneCmd(templateCmd);
        }

        // Bind parameters to the CLONED command
        if (Object.keys(queryParams).length > 0) {
            this.parser._bindParameters(cmd, queryParams);
        }

        if (cmd.type === 'ERROR') return `Error: ${cmd.message}`;

        // POS RONDA: Security Check
        if (cmd.table && !cmd.table.startsWith('_')) {
            const action = (cmd.type === 'SELECT' || cmd.type === 'BLUSUKAN' || cmd.type === 'SEARCH' || cmd.type === 'AGGREGATE') ? 'read' : 'write';
            try {
                this.securityManager.check(currentUser, cmd.table, action);
            } catch (e) {
                return e.message;
            }
        }

        try {
            // Check if it's a known executor type
            if (this.executors[cmd.type]) {
                const executor = this.executors[cmd.type];

                // Transaction check
                if (['INSERT', 'DELETE', 'UPDATE'].includes(cmd.type) && this.transactionManager.isActive()) {
                    return this.transactionManager.bufferOperation(cmd.type, cmd);
                }

                // Special case for SELECT view resolution
                if (cmd.type === 'SELECT' && this.viewManager.isView(cmd.table)) {
                    return this.viewManager.executeView(cmd.table, cmd.criteria);
                }

                const result = executor.execute(cmd, queryParams);

                // Hooks
                if (['INSERT', 'DELETE', 'UPDATE'].includes(cmd.type)) {
                    this.triggerManager.handleEvent(cmd.type, cmd.table);

                    if (cmd.type === 'INSERT') {
                        if (cmd.values) this.searchManager.indexRow(cmd.table, cmd.values.id || Date.now(), cmd.values);
                    }
                }

                return result;
            }

            switch (cmd.type) {
                case 'CREATE_TABLE':
                    return this.tableManager.createTable(cmd.table);

                case 'SHOW_TABLES':
                    return this.tableManager.showTables();

                case 'SHOW_INDEXES':
                    return this.indexManager.showIndexes(cmd.table);

                case 'DROP_TABLE':
                    return this.tableManager.dropTable(cmd.table);

                case 'CREATE_INDEX':
                    return this.indexManager.createIndex(cmd.table, cmd.field);

                case 'EXPLAIN':
                    return this._explain(cmd.innerCommand);

                case 'BEGIN_TRANSACTION':
                    return this.transactionManager.begin();

                case 'COMMIT':
                    return this.transactionManager.commit();

                case 'ROLLBACK':
                    return this.transactionManager.rollback();

                case 'CREATE_VIEW':
                    return this.viewManager.createView(cmd.viewName, cmd.selectCommand);

                case 'DROP_VIEW':
                    return this.viewManager.dropView(cmd.viewName);

                case 'CREATE_TRIGGER':
                    return this.triggerManager.createTrigger(cmd.name, cmd.event, cmd.table, cmd.action);

                case 'DROP_TRIGGER':
                    return this.triggerManager.dropTrigger(cmd.name);

                case 'SAVE_PROCEDURE':
                    return this.procedureManager.saveProcedure(cmd.name, cmd.body);

                case 'EXECUTE_PROCEDURE':
                    return this.procedureManager.executeProcedure(cmd.name);

                case 'DROP_PROCEDURE':
                    return this.procedureManager.dropProcedure(cmd.name);

                case 'CONFIGURE_REPLICATION':
                    return this.replicationManager.configure(cmd.role, cmd.host, cmd.port);

                case 'FULLTEXT_SEARCH':
                    return this.searchManager.search(cmd.table, cmd.term);

                case 'GRANT_PERMISSION':
                    return this.securityManager.grant(cmd.user, cmd.table, cmd.action);

                case 'REVOKE_PERMISSION':
                    return this.securityManager.revoke(cmd.user, cmd.table, cmd.action);

                default:
                    return `Perintah tidak dikenal atau belum diimplementasikan di Engine Refactor.`;
            }
        } catch (e) {
            return `Error: ${e.message}`;
        }
    }

    // --- Core Data Access (Low Level) ---
    // Kept here as it's the fundamental connection between Pager and Logic
    // Could eventually move to TableScanner service

    // Backward compatibility wrapper for old internal calls (if any remain)
    _findTableEntry(name) {
        return this.tableManager.findTableEntry(name);
    }

    // Backward compatibility wrapper for internal calls
    _checkMatch(obj, criteria) {
        return this.conditionEvaluator.checkMatch(obj, criteria);
    }

    // Wrapper for index update/removal if needed by old code (though logic moved to indexManager)
    _updateIndexes(t, n, o) { this.indexManager.updateIndexes(t, n, o); }
    _removeFromIndexes(t, d) { this.indexManager.removeFromIndexes(t, d); }
    _insert(t, d) { return this.insertExecutor.insertMany(t, [d]); }
    _updateTableLastPage(t, p) { this.tableManager.updateTableLastPage(t, p); }
    _delete(t, c, f) { return this.deleteExecutor.delete(t, c, f); }

    // Modifiy _scanTable to allow returning extended info (pageId) for internal use
    _scanTable(entry, criteria, limit = null, returnRaw = false) {
        let currentPageId = entry.startPage;
        const results = [];
        const effectiveLimit = limit || Infinity;

        // OPTIMIZATION: Pre-compute condition check for hot path
        const hasSimpleCriteria = criteria && !criteria.type && criteria.key && criteria.op;
        const criteriaKey = hasSimpleCriteria ? criteria.key : null;
        const criteriaOp = hasSimpleCriteria ? criteria.op : null;
        const criteriaVal = hasSimpleCriteria ? criteria.val : null;

        while (currentPageId !== 0 && results.length < effectiveLimit) {
            // Returns { next: uint32, items: Array<Object> }
            const pageData = this.pager.readPageObjects(currentPageId);

            for (const obj of pageData.items) {
                if (results.length >= effectiveLimit) break;

                // OPTIMIZATION: Inline simple condition check (hot path)
                let matches = true;
                if (hasSimpleCriteria) {
                    const val = obj[criteriaKey];
                    // Inline simple checks for speed
                    switch (criteriaOp) {
                        case '=': matches = (val == criteriaVal); break;
                        case '>': matches = (val > criteriaVal); break;
                        case '<': matches = (val < criteriaVal); break;
                        case '>=': matches = (val >= criteriaVal); break;
                        case '<=': matches = (val <= criteriaVal); break;
                        case '!=': matches = (val != criteriaVal); break;
                        case 'LIKE':
                            const pattern = criteriaVal.replace(/%/g, '.*').replace(/_/g, '.');
                            matches = new RegExp('^' + pattern + '$', 'i').test(val);
                            break;
                        default:
                            matches = this.conditionEvaluator.checkSingleCondition(obj, criteria);
                    }
                } else if (criteria) {
                    matches = this.conditionEvaluator.checkMatch(obj, criteria);
                }

                if (matches) {
                    if (returnRaw) {
                        // Inject Page Hint
                        Object.defineProperty(obj, '_pageId', {
                            value: currentPageId,
                            enumerable: false, // Hidden
                            writable: true
                        });
                        results.push(obj);
                    } else {
                        results.push(obj);
                    }
                }
            }

            currentPageId = pageData.next;
        }
        return results;
    }

    /**
     * EXPLAIN - Analyze query execution plan
     * Returns information about how the query would be executed
     */
    _explain(cmd) {
        const plan = {
            type: cmd.type,
            table: cmd.table,
            steps: []
        };

        switch (cmd.type) {
            case 'SELECT': {
                const entry = this.tableManager.findTableEntry(cmd.table);
                if (!entry) {
                    plan.error = `Table '${cmd.table}' not found`;
                    return plan;
                }

                // Check if joins are used
                if (cmd.joins && cmd.joins.length > 0) {
                    plan.steps.push({
                        operation: 'SCAN',
                        table: cmd.table,
                        method: 'Full Table Scan',
                        reason: 'Base table for JOIN'
                    });

                    for (const join of cmd.joins) {
                        const joinType = join.type || 'INNER';
                        const useHashJoin = join.on && join.on.op === '=';
                        plan.steps.push({
                            operation: `${joinType} JOIN`,
                            table: join.table,
                            method: useHashJoin ? 'Hash Join' : 'Nested Loop Join',
                            condition: join.on ? `${join.on.left} ${join.on.op} ${join.on.right}` : 'CROSS'
                        });
                    }
                } else if (cmd.criteria) {
                    // Check index usage
                    const indexKey = `${cmd.table}.${cmd.criteria.key}`;
                    const hasIndex = this.indexes.has(indexKey);

                    if (hasIndex && cmd.criteria.op === '=') {
                        plan.steps.push({
                            operation: 'INDEX SCAN',
                            table: cmd.table,
                            index: indexKey,
                            method: 'B-Tree Index Lookup',
                            condition: `${cmd.criteria.key} ${cmd.criteria.op} ${JSON.stringify(cmd.criteria.val)}`
                        });
                    } else {
                        plan.steps.push({
                            operation: 'TABLE SCAN',
                            table: cmd.table,
                            method: hasIndex ? 'Full Scan (index not usable for this operator)' : 'Full Table Scan',
                            condition: `${cmd.criteria.key} ${cmd.criteria.op} ${JSON.stringify(cmd.criteria.val)}`
                        });
                    }
                } else {
                    plan.steps.push({
                        operation: 'TABLE SCAN',
                        table: cmd.table,
                        method: 'Full Table Scan',
                        reason: 'No WHERE clause'
                    });
                }

                // DISTINCT step
                if (cmd.distinct) {
                    plan.steps.push({
                        operation: 'DISTINCT',
                        method: 'Hash-based deduplication'
                    });
                }

                // Sorting step
                if (cmd.sort) {
                    plan.steps.push({
                        operation: 'SORT',
                        field: cmd.sort.by,
                        direction: cmd.sort.order || 'ASC'
                    });
                }

                // Limit/Offset step
                if (cmd.limit || cmd.offset) {
                    plan.steps.push({
                        operation: 'LIMIT/OFFSET',
                        limit: cmd.limit || 'none',
                        offset: cmd.offset || 0
                    });
                }

                // Projection step
                if (cmd.cols && !(cmd.cols.length === 1 && cmd.cols[0] === '*')) {
                    plan.steps.push({
                        operation: 'PROJECT',
                        columns: cmd.cols
                    });
                }
                break;
            }

            case 'DELETE':
            case 'UPDATE': {
                const entry = this.tableManager.findTableEntry(cmd.table);
                if (!entry) {
                    plan.error = `Table '${cmd.table}' not found`;
                    return plan;
                }

                if (cmd.criteria) {
                    const indexKey = `${cmd.table}.${cmd.criteria.key}`;
                    const hasIndex = this.indexes.has(indexKey);

                    plan.steps.push({
                        operation: 'SCAN',
                        table: cmd.table,
                        method: hasIndex && cmd.criteria.op === '=' ? 'Index-assisted scan' : 'Full Table Scan',
                        condition: `${cmd.criteria.key} ${cmd.criteria.op} ${JSON.stringify(cmd.criteria.val)}`
                    });
                } else {
                    plan.steps.push({
                        operation: 'SCAN',
                        table: cmd.table,
                        method: 'Full Table Scan',
                        reason: 'No WHERE clause - affects all rows'
                    });
                }

                plan.steps.push({
                    operation: cmd.type,
                    table: cmd.table,
                    method: 'In-place modification'
                });
                break;
            }

            case 'AGGREGATE': {
                plan.steps.push({
                    operation: 'SCAN',
                    table: cmd.table,
                    method: cmd.criteria ? 'Filtered Scan' : 'Full Table Scan'
                });

                if (cmd.groupBy) {
                    plan.steps.push({
                        operation: 'GROUP',
                        field: cmd.groupBy,
                        method: 'Hash-based grouping'
                    });
                }

                plan.steps.push({
                    operation: 'AGGREGATE',
                    function: cmd.func,
                    field: cmd.field || '*'
                });

                if (cmd.having) {
                    plan.steps.push({
                        operation: 'HAVING',
                        condition: `${cmd.having.field} ${cmd.having.op} ${cmd.having.val}`
                    });
                }
                break;
            }
        }

        // Add available indexes info
        const tableIndexes = [];
        for (const [key] of this.indexes) {
            if (key.startsWith(cmd.table + '.')) {
                tableIndexes.push(key);
            }
        }
        if (tableIndexes.length > 0) {
            plan.availableIndexes = tableIndexes;
        }

        return plan;
    }
}

module.exports = SawitDB;
