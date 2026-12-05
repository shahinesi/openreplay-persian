/* Modified in the ShahrMan OpenReplay fork; original Assist Server is ELv2. */
const {
    extractPeerId,
} = require("./helper");
const {
    IDENTITIES,
    EVENTS_DEFINITION,
    extractSessionInfo,
    errorHandler,
    agentCanCall,
    agentMaySend,
    verifySupportConsent,
} = require("./assistHelper");
const {
    startAssist,
    endAssist,
    handleEvent
} = require("./stats");
const {
    getServer
} = require('../utils/wsServer');
const {
    IncreaseTotalWSConnections,
    IncreaseTotalRooms,
} = require('../utils/metrics');
/* Modified in the ShahrMan OpenReplay fork; original Assist Server is ELv2. */
const {logger} = require('./logger');
const deepMerge = require('@fastify/deepmerge')({all: true});
const supportConsents = new Map();
const revokedConsentTokens = new Map();
const consumedConsentTokens = new Map();

function pruneConsentTokens(now = Math.floor(Date.now() / 1000)) {
    for (const [jti, expiresAt] of revokedConsentTokens) {
        if (expiresAt <= now) revokedConsentTokens.delete(jti);
    }
    for (const [jti, expiresAt] of consumedConsentTokens) {
        if (expiresAt <= now) consumedConsentTokens.delete(jti);
    }
}
const SENSITIVE_SESSION_EVENTS = new Set(['messages', 'messages_gz']);

function consentKey(roomId, agentId) {
    return `${roomId}:${agentId}`;
}

function getAgentConsent(roomId, agentId, permission) {
    const scopes = supportConsents.get(consentKey(roomId, agentId));
    const grant = scopes && scopes.get(permission);
    if (!grant) return false;
    if (grant.exp && grant.exp <= Math.floor(Date.now() / 1000)) {
        scopes.delete(permission);
        if (!scopes.size) supportConsents.delete(consentKey(roomId, agentId));
        return false;
    }
    return true;
}

function putAgentConsent(roomId, agentId, permission, claims = {}) {
    const key = consentKey(roomId, agentId);
    if (!supportConsents.has(key)) supportConsents.set(key, new Map());
    supportConsents.get(key).set(permission, claims);
}

function revokeAgentConsent(roomId, agentId, permission) {
    const key = consentKey(roomId, agentId);
    const scopes = supportConsents.get(key);
    if (!scopes) return;
    const grant = scopes.get(permission);
    if (grant?.jti && grant?.exp) revokedConsentTokens.set(grant.jti, grant.exp);
    scopes.delete(permission);
    if (!scopes.size) supportConsents.delete(key);
}

async function findAgentById(io, roomId, agentId) {
    const connected = await io.in(roomId).fetchSockets();
    return connected.find(socket => socket.handshake.query.identity === IDENTITIES.agent &&
        String(socket.data?.supportAgentId || '') === String(agentId));
}

const findSessionSocketId = async (io, roomId, tabId) => {
    let pickFirstSession = tabId === undefined;
    const connected_sockets = await io.in(roomId).fetchSockets();
    for (let socket of connected_sockets) {
        if (socket.handshake.query.identity === IDENTITIES.session) {
            if (pickFirstSession) {
                return socket.id;
            } else if (socket.handshake.query.tabId === tabId) {
                return socket.id;
            }
        }
    }
    return null;
};

async function getRoomData(io, roomID) {
    let tabsCount = 0, agentsCount = 0, tabIDs = [], agentIDs = [], config = null, agentInfos = [];
    const connected_sockets = await io.in(roomID).fetchSockets();
    if (connected_sockets.length > 0) {
        for (let socket of connected_sockets) {
            if (socket.handshake.query.identity === IDENTITIES.session) {
                tabsCount++;
                tabIDs.push(socket.handshake.query.tabId);
            } else {
                agentsCount++;
                agentIDs.push(socket.id);
                agentInfos.push({ ...socket.handshake.query.agentInfo, socketId: socket.id });
                if (socket.handshake.query.config !== undefined) {
                    config = socket.handshake.query.config;
                }
            }
        }
    } else {
        tabsCount = -1;
        agentsCount = -1;
        agentInfos = [];
        agentIDs = [];
    }
    return {tabsCount, agentsCount, tabIDs, agentIDs, config, agentInfos};
}

function processNewSocket(socket) {
    socket._connectedAt = new Date();
    let {projectKey: connProjectKey, sessionId: connSessionId, tabId: connTabId} = extractPeerId(socket.handshake.query.peerId);
    const tokenSessionId = socket.decoded && socket.decoded.sessionId;
    if (socket.handshake.query.identity === IDENTITIES.session && tokenSessionId) {
        if (tokenSessionId !== connSessionId) {
            logger.warn(`peerId sessionId:${connSessionId} differs from token sessionId:${tokenSessionId}, using token`);
        }
        connSessionId = tokenSessionId;
    }
    socket.handshake.query.roomId = `${connProjectKey}-${connSessionId}`;
    socket.handshake.query.projectKey = connProjectKey;
    socket.handshake.query.sessId = connSessionId;
    socket.handshake.query.tabId = connTabId;
    logger.debug(`connProjectKey:${connProjectKey}, connSessionId:${connSessionId}, connTabId:${connTabId}, roomId:${socket.handshake.query.roomId}`);
}

async function onConnect(socket) {
    logger.debug(`WS started:${socket.id}, Query:${JSON.stringify(socket.handshake.query)}`);
    const peer = typeof socket.handshake.query.peerId === 'string' ? extractPeerId(socket.handshake.query.peerId) : {};
    if (!Object.values(IDENTITIES).includes(socket.handshake.query.identity) || !peer.projectKey || !peer.sessionId) {
        logger.debug(`unknown identity or malformed peerId, refusing connexion`);
        return socket.disconnect();
    }
    if (socket.handshake.query.identity === IDENTITIES.session && socket.handshake.query.sessionInfo === undefined) {
        logger.debug(`sessionInfo is undefined, refusing connexion`);
        return socket.disconnect();
    }
    processNewSocket(socket);
    if (socket.handshake.query.identity === IDENTITIES.agent) {
        socket.data.supportAgentId = socket.decoded?.agentId === undefined
            ? ''
            : String(socket.decoded.agentId);
        socket.data.supportProjectId = socket.decoded?.projectId;
        socket.data.supportCanView = socket.decoded?.canView !== false;
        socket.data.supportCanControl = socket.decoded?.canControl === undefined
            ? socket.decoded?.canCall !== false
            : socket.decoded.canControl === true;
        socket.data.supportCanCall = socket.decoded?.canCall !== false;
    }
    IncreaseTotalWSConnections(socket.handshake.query.identity);

    const io = getServer();
    const {tabsCount, agentsCount, tabIDs, agentInfos, agentIDs, config} = await getRoomData(io, socket.handshake.query.roomId);

    if (socket.handshake.query.identity === IDENTITIES.session) {
        // Check if session with the same tabID already connected, if so, refuse new connexion
        if (tabsCount > 0) {
            for (let tab of tabIDs) {
                if (tab === socket.handshake.query.tabId) {
                    logger.debug(`session already connected, refusing new connexion, peerId: ${socket.handshake.query.peerId}`);
                    io.to(socket.id).emit(EVENTS_DEFINITION.emit.SESSION_ALREADY_CONNECTED);
                    return socket.disconnect();
                }
            }
        }
        if (!extractSessionInfo(socket)) {
            return socket.disconnect();
        }
        if (tabsCount < 0) {
            // New session creates new room
            IncreaseTotalRooms();
        }
        // Inform all connected agents about reconnected session
        if (agentsCount > 0) {
            logger.debug(`notifying new session about agent-existence`);
            io.to(socket.id).emit(EVENTS_DEFINITION.emit.WEBRTC_CONFIG, config);
            io.to(socket.id).emit(EVENTS_DEFINITION.emit.AGENTS_CONNECTED, agentIDs);
            io.to(socket.id).emit(EVENTS_DEFINITION.emit.AGENTS_INFO_CONNECTED, agentInfos);
            socket.to(socket.handshake.query.roomId).emit(EVENTS_DEFINITION.emit.SESSION_RECONNECTED, socket.id);
        }
    } else if (tabsCount <= 0) {
        logger.debug(`notifying new agent about no SESSIONS with peerId:${socket.handshake.query.peerId}`);
        io.to(socket.id).emit(EVENTS_DEFINITION.emit.NO_SESSIONS);
    }
    await socket.join(socket.handshake.query.roomId);

    logger.debug(`${socket.id} joined room:${socket.handshake.query.roomId}, as:${socket.handshake.query.identity}, connections:${agentsCount + tabsCount + 1}`)

    if (socket.handshake.query.identity === IDENTITIES.agent) {
        if (socket.handshake.query.agentInfo !== undefined) {
            try {
                socket.handshake.query.agentInfo = JSON.parse(socket.handshake.query.agentInfo);
            } catch (e) {
                logger.debug(`invalid agentInfo, peerId: ${socket.handshake.query.peerId}, err: ${e.message}`);
                return socket.disconnect();
            }
            socket.handshake.query.agentID = socket.handshake.query.agentInfo?.id;
            // Identity fields come from the API-signed agent JWT, not the
            // client-controlled handshake payload.
            if (socket.decoded?.agentId !== undefined) {
                socket.handshake.query.agentInfo.id = socket.decoded.agentId;
                const numericAgentId = Number(socket.decoded.agentId);
                if (Number.isSafeInteger(numericAgentId) && numericAgentId > 0) {
                    socket.handshake.query.agentInfo.id = numericAgentId;
                }
                socket.handshake.query.agentInfo.name = socket.decoded.agentName || '';
                socket.handshake.query.agentInfo.email = socket.decoded.agentEmail || '';
                socket.handshake.query.agentID = socket.decoded.agentId;
                socket.data.supportAgentId = String(socket.decoded.agentId);
                socket.data.supportProjectId = socket.decoded.projectId;
                socket.data.supportCanView = socket.decoded.canView !== false;
                socket.data.supportCanControl = socket.decoded.canControl === undefined
                    ? socket.decoded.canCall !== false
                    : socket.decoded.canControl === true;
                socket.data.supportCanCall = socket.decoded.canCall !== false;
            }
            // Stats
            startAssist(socket, socket.handshake.query.agentID);
        }
        io.to(socket.handshake.query.roomId).emit(EVENTS_DEFINITION.emit.WEBRTC_CONFIG, socket.handshake.query.config);
        socket.to(socket.handshake.query.roomId).emit(EVENTS_DEFINITION.emit.NEW_AGENT, socket.id, { ...socket.handshake.query.agentInfo });
    }

    // Set disconnect handler
    socket.on('disconnect', () => onDisconnect(socket));

    // Handle update event
    socket.on(EVENTS_DEFINITION.listen.UPDATE_EVENT, (...args) => onUpdateEvent(socket, ...args));

    // Handle webrtc events
    socket.on(EVENTS_DEFINITION.listen.WEBRTC_AGENT_CALL, (...args) => onWebrtcAgentHandler(socket, ...args));

    // Handle errors
    socket.on(EVENTS_DEFINITION.listen.ERROR, err => errorHandler(EVENTS_DEFINITION.listen.ERROR, err));
    socket.on(EVENTS_DEFINITION.listen.CONNECT_ERROR, err => errorHandler(EVENTS_DEFINITION.listen.CONNECT_ERROR, err));
    socket.on(EVENTS_DEFINITION.listen.CONNECT_FAILED, err => errorHandler(EVENTS_DEFINITION.listen.CONNECT_FAILED, err));

    // Handle all other events
    socket.onAny((eventName, ...args) => onAny(socket, eventName, ...args));
}

async function onDisconnect(socket) {
    logger.debug(`${socket.id} disconnected from ${socket.handshake.query.roomId}`);

    if (socket.handshake.query.identity === IDENTITIES.agent) {
        socket.to(socket.handshake.query.roomId).emit(EVENTS_DEFINITION.emit.AGENT_DISCONNECT, socket.id);
        // Stats
        endAssist(socket, socket.handshake.query.agentID);
    }
    logger.debug("checking for number of connected agents and sessions");
    const io = getServer();
    let {tabsCount, agentsCount, tabIDs, agentIDs} = await getRoomData(io, socket.handshake.query.roomId);

    if (tabsCount === -1 && agentsCount === -1) {
        logger.debug(`room not found: ${socket.handshake.query.roomId}`);
        return;
    }
    if (tabsCount === 0) {
        logger.debug(`notifying everyone in ${socket.handshake.query.roomId} about no SESSIONS`);
        socket.to(socket.handshake.query.roomId).emit(EVENTS_DEFINITION.emit.NO_SESSIONS);
    }
    if (agentsCount === 0) {
        logger.debug(`notifying everyone in ${socket.handshake.query.roomId} about no AGENTS`);
        socket.to(socket.handshake.query.roomId).emit(EVENTS_DEFINITION.emit.NO_AGENTS);
    }
}

async function onUpdateEvent(socket, ...args) {
    logger.debug(`${socket.id} sent update event.`);
    if (socket.handshake.query.identity !== IDENTITIES.session) {
        logger.debug('Ignoring update event.');
        return
    }

    args[0] = updateSessionData(socket, args[0])
    socket.handshake.query.sessionInfo = deepMerge(socket.handshake.query.sessionInfo, args[0]?.data, {tabId: args[0]?.meta?.tabId});

    // Update sessionInfo for all agents in the room
    const io = getServer();
    const connected_sockets = await io.in(socket.handshake.query.roomId).fetchSockets();
    for (let item of connected_sockets) {
        if (item.handshake.query.identity === IDENTITIES.session && item.handshake.query.sessionInfo) {
            item.handshake.query.sessionInfo = deepMerge(item.handshake.query.sessionInfo, args[0]?.data, {tabId: args[0]?.meta?.tabId});
        } else if (item.handshake.query.identity === IDENTITIES.agent) {
            socket.to(item.id).emit(EVENTS_DEFINITION.listen.UPDATE_EVENT, args[0]);
        }
    }
}

async function onWebrtcAgentHandler(socket, ...args) {
    if (socket.handshake.query.identity === IDENTITIES.agent) {
        if (!agentCanCall(socket)) {
            logger.debug(`${socket.id} has no call permission, dropping webrtc agent event`);
            return;
        }
        const agentIdToConnect = args[0]?.data?.toAgentId;
        logger.debug(`${socket.id} sent webrtc event to agent:${agentIdToConnect}`);
        if (agentIdToConnect && socket.handshake.sessionData.AGENTS_CONNECTED.includes(agentIdToConnect)) {
            socket.to(agentIdToConnect).emit(EVENTS_DEFINITION.listen.WEBRTC_AGENT_CALL, args[0]);
        }
    }
}

async function onAny(socket, eventName, ...args) {
    if (Object.values(EVENTS_DEFINITION.listen).indexOf(eventName) >= 0) {
        logger.debug(`received event:${eventName}, should be handled by another listener, stopping onAny.`);
        return
    }
    args[0] = updateSessionData(socket, args[0])
    if (socket.handshake.query.identity === IDENTITIES.session) {
        const io = getServer();
        const eventData = args[0]?.data;
        const roomId = socket.handshake.query.roomId;
        if (eventName === 'support_consent_granted') {
            pruneConsentTokens();
            if (eventData?.source === 'user-confirmation' && eventData?.permission === 'call') {
                const agentId = String(eventData?.agentId || '');
                const agent = agentId ? await findAgentById(io, roomId, agentId) : null;
                if (agent?.data?.supportCanCall) putAgentConsent(roomId, agentId, 'call', { exp: Math.floor(Date.now() / 1000) + 1800, source: 'user-confirmation' });
                else return;
            } else {
            const claims = verifySupportConsent(eventData?.consentToken);
            const agentId = String(eventData?.agentId || '');
            const authorizedAgent = claims ? await findAgentById(io, roomId, agentId) : null;
            if (!claims || !authorizedAgent || String(claims.projectId) !== String(authorizedAgent.data?.supportProjectId) ||
                claims.permission !== eventData?.permission ||
                authorizedAgent.data?.[`supportCan${claims?.permission === 'view' ? 'View' : claims?.permission === 'control' ? 'Control' : 'Call'}`] !== true ||
                revokedConsentTokens.has(claims.jti) ||
                consumedConsentTokens.has(claims.jti) ||
                claims.agentId !== agentId || claims.sessionId !== String(socket.handshake.query.sessId) ||
                claims.projectKey !== String(socket.handshake.query.projectKey) ||
                claims.userId !== String(socket.handshake.query.sessionInfo?.userID || '')) {
                logger.warn('Rejected invalid ShahrMan consent grant');
                socket.emit('support_consent_denied', { agentId, permission: eventData?.permission, tokenId: claims?.jti });
                return;
            }
            // A signed grant is single-use. The browser requests a fresh token
            // for reconnect/refresh, so replaying the same jti is unnecessary.
            consumedConsentTokens.set(claims.jti, claims.exp);
            putAgentConsent(roomId, agentId, claims.permission, claims);
            socket.emit('support_consent_verified', {
                agentId,
                permission: claims.permission,
                tokenId: claims.jti,
            });
            }
        } else if (eventName === 'support_consent_revoked') {
            if (['view', 'control', 'call'].includes(eventData?.permission)) {
                const agentId = String(eventData?.agentId || '');
                revokeAgentConsent(roomId, agentId, eventData.permission);
                if (eventData.permission === 'view') {
                    revokeAgentConsent(roomId, agentId, 'control');
                    revokeAgentConsent(roomId, agentId, 'call');
                }
            }
        } else if (eventName === 'session_confirm_accepted') {
            const agentId = String(eventData?.agentId || '');
            const agent = agentId ? await findAgentById(io, roomId, agentId) : null;
            if (eventData?.source === 'user-confirmation' && agent && agent.data?.supportAgentId === agentId && agent.data?.supportCanView) {
                putAgentConsent(roomId, agentId, 'view', { exp: Math.floor(Date.now() / 1000) + 1800, source: 'user-confirmation' });
            }
        } else if (eventName === 'support_manual_consent_granted') {
            const agentSocketId = String(eventData?.agentSocketId || '');
            const agents = await io.in(roomId).fetchSockets();
            const agent = agents.find(item => item.id === agentSocketId && item.handshake.query.identity === IDENTITIES.agent);
            if (agent && eventData?.permission === 'control' &&
                String(agent.data?.supportAgentId || '') === String(eventData?.agentId || '') &&
                agent.data?.supportCanControl) {
                putAgentConsent(roomId, String(agent.data.supportAgentId), 'control', { exp: Math.floor(Date.now() / 1000) + 1800, source: 'user-confirmation' });
            }
        } else if (eventName === 'control_rejected') {
            const agentSocketId = String(eventData || '');
            const agents = await io.in(roomId).fetchSockets();
            const agent = agents.find(item => item.id === agentSocketId && item.handshake.query.identity === IDENTITIES.agent);
            if (agent?.data?.supportAgentId) {
                revokeAgentConsent(roomId, String(agent.data.supportAgentId), 'control');
            }
        } else if (eventName === 'call_end') {
            const agentId = String(eventData?.fromAgentId || eventData || '');
            if (agentId) revokeAgentConsent(roomId, agentId, 'call');
        }
        logger.debug(`received event:${eventName}, from:${socket.handshake.query.identity}, sending message to room:${socket.handshake.query.roomId}`);
        if (SENSITIVE_SESSION_EVENTS.has(eventName)) {
            const agents = await io.in(roomId).fetchSockets();
            for (const agent of agents) {
                if (agent.handshake.query.identity === IDENTITIES.agent &&
                    getAgentConsent(roomId, String(agent.data?.supportAgentId || ''), 'view')) {
                    io.to(agent.id).emit(eventName, args[0]);
                }
            }
        } else {
            socket.to(roomId).emit(eventName, args[0]);
        }
    } else {
        const agentId = String(socket.data?.supportAgentId || '');
        const hasControlConsent = getAgentConsent(socket.handshake.query.roomId, agentId, 'control');
        const hasCallConsent = getAgentConsent(socket.handshake.query.roomId, agentId, 'call');
        if (!agentMaySend(socket, eventName, hasControlConsent, hasCallConsent)) {
            logger.debug(`${socket.id} has no call permission, dropping event:${eventName}`);
            return;
        }
        // Stats
        handleEvent(eventName, socket, args[0]);
        logger.debug(`received event:${eventName}, from:${socket.handshake.query.identity}, sending message to session of room:${socket.handshake.query.roomId}`);
        const io = getServer();
        let socketId = await findSessionSocketId(io, socket.handshake.query.roomId, args[0]?.meta?.tabId);
        if (socketId === null) {
            logger.debug(`session not found for:${socket.handshake.query.roomId}`);
            io.to(socket.id).emit(EVENTS_DEFINITION.emit.NO_SESSIONS);
        } else {
            logger.debug("message sent");
            if (eventName === 'release_control') {
                revokeAgentConsent(socket.handshake.query.roomId, agentId, 'control');
            } else if (eventName === 'call_end') {
                revokeAgentConsent(socket.handshake.query.roomId, agentId, 'call');
            }
            io.to(socketId).emit(eventName, socket.id, args[0]);
        }
    }
}

// Back compatibility (add top layer with meta information)
function updateSessionData(socket, sessionData) {
    if (sessionData?.meta === undefined && socket.handshake.query.identity === IDENTITIES.session) {
        sessionData = {meta: {tabId: socket.handshake.query.tabId, version: 1}, data: sessionData};
    }
    return sessionData
}

module.exports = {
    onConnect,
}
