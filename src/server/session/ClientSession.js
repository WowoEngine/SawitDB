class ClientSession {
    constructor(socket, clientId) {
        this.socket = socket;
        this.clientId = clientId;
        this.authenticated = false;
        this.user = null; // Store authenticated user
        this.currentDatabase = null;
        this.connectedAt = Date.now();
    }

    setAuth(isAuthenticated, username = null) {
        this.authenticated = isAuthenticated;
        this.user = isAuthenticated ? username : null;
    }

    setDatabase(databaseName) {
        this.currentDatabase = databaseName;
    }
}

module.exports = ClientSession;
