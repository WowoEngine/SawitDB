class QueryExecutor {
    constructor(db) {
        this.db = db;
    }

    execute(cmd, params = {}) {
        throw new Error("Method 'execute' must be implemented");
    }

    checkSecurity(table, action, user = 'admin') {
        if (this.db.securityManager) {
            this.db.securityManager.check(user, table, action);
        }
    }
}

module.exports = QueryExecutor;
