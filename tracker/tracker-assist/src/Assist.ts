/* eslint-disable @typescript-eslint/no-empty-function */
import type { Socket } from "socket.io-client";
import { connect } from "socket.io-client";
import type { Properties } from "csstype";
import { App } from "@openreplay/tracker";

import RequestLocalStream, { LocalStream } from "./LocalStream.js";
import { hasTag } from "./guards.js";
import RemoteControl, { RCStatus } from "./RemoteControl.js";
import CallWindow from "./CallWindow.js";
import AnnotationCanvas from "./AnnotationCanvas.js";
import ConfirmWindow from "./ConfirmWindow/ConfirmWindow.js";
import {
  callConfirmDefault,
  sessionConfirmDefault,
} from "./ConfirmWindow/defaults.js";
import type { Options as ConfirmOptions } from "./ConfirmWindow/defaults.js";
import ScreenRecordingState from "./ScreenRecordingState.js";
import { pkgVersion } from "./version.js";
import Canvas from "./Canvas.js";
import { gzip } from "fflate";

const textEncoder = new TextEncoder();

// sessionStorage flag used by Autostart.Continuation to survive page reloads
const SS_CONTINUE_KEY = "__openreplay_assist_continue";
// sessionStorage flag: user already approved session viewing (requestConfirm
// mode), so a page reload doesn't re-prompt
const SS_CONFIRM_KEY = "__openreplay_session_confirm";

/**
 * Events allowed out of the socket before the user approved session viewing.
 * They carry no replay or media payload: session metadata (live-session list,
 * tab activity, page title, call flags) and the confirmation handshake. Replay
 * data ("messages"/"messages_gz"), calls, remote control and canvas streams
 * stay blocked until approval.
 */
const PRE_CONFIRM_ALLOWED_EVENTS = new Set([
  "UPDATE_SESSION",
  "session_confirm_pending",
  "session_confirm_accepted",
  "session_confirm_rejected",
]);

/**
 * Controls when assist connects to the server.
 */
export enum Autostart {
  /** Never auto-connect; assist starts only via an explicit start() call. */
  Disabled = "disabled",
  /**
   * Auto-connect on reload only if start() was called earlier in this
   * browser session (persisted in sessionStorage). stop() cancels it.
   */
  Continuation = "continuation",
  /** Always auto-connect on tracker start (default, legacy behavior). */
  Auto = "auto",
}

type StartEndCallback = (agentInfo?: Record<string, any>) => (() => any) | void;

interface AgentInfo {
  config: string;
  email: string;
  id: number;
  name: string;
  peerId: string;
  query: string;
  socketId?: string;
}

export type SupportConsentPermission = "view" | "control" | "call";
export interface SupportConsentRequest {
  projectKey: string;
  sessionId: string;
  userId: string;
  agentId: string;
  supportTeamId?: string;
  agentName?: string;
  agentEmail?: string;
  permission: SupportConsentPermission;
}
export interface SupportConsentResult {
  allowed: boolean;
  /** Short-lived, signed grant. The Assist server must validate it before forwarding scoped events. */
  consentToken?: string;
  expiresAt?: string;
  reason?: string;
}
export type SupportConsentProvider = (
  request: SupportConsentRequest,
) => Promise<SupportConsentResult>;

export interface Options {
  /** Backend authorization bridge. Missing/denied grants fail closed without an Assist confirmation dialog. */
  supportConsentProvider?: SupportConsentProvider;
  onAgentConnect: StartEndCallback;
  onCallStart: StartEndCallback;
  onRemoteControlStart: StartEndCallback;
  onRecordingRequest?: (agentInfo: Record<string, any>) => any;
  onCallDeny?: () => any;
  onRemoteControlDeny?: (agentInfo: Record<string, any>) => any;
  onRecordingDeny?: (agentInfo: Record<string, any>) => any;
  /** Called when the user approves session viewing (requestConfirm mode). */
  onSessionConfirmApprove?: (agentInfo: Record<string, any>) => any;
  /** Called when the user denies session viewing (requestConfirm mode). */
  onSessionConfirmDeny?: (agentInfo: Record<string, any>) => any;
  onDragCamera?: (dx: number, dy: number) => void;
  session_calling_peer_key: string;
  session_control_peer_key: string;
  callConfirm: ConfirmOptions;
  controlConfirm: ConfirmOptions;
  recordingConfirm: ConfirmOptions;
  /** Text/style customization for the session view confirmation popup. */
  sessionConfirm: ConfirmOptions;
  socketHost?: string;

  // @deprecated
  confirmText?: string;
  // @deprecated
  confirmStyle?: Properties;

  serverURL: string;
  callUITemplate?: string;
  compressionEnabled: boolean;
  /**
   * Minimum amount of messages in a batch to trigger compression run
   * @default 5000
   */
  compressionMinBatchSize: number;
  /**
   * Show only the first part of an agent's name in the call popup
   * (e.g. "One Two" -> "One").
   * @default false
   */
  agentShortNames: boolean;
  /**
   * Postpone assist start until a userID is set on the session.
   * @default false
   */
  ignoreAnonymous: boolean;
  /**
   * When assist connects to the server:
   * - Autostart.Auto (default): always on tracker start.
   * - Autostart.Disabled: only via an explicit start() call.
   * - Autostart.Continuation: only via start(), but the choice is remembered
   *   in sessionStorage so it auto-continues across page reloads until stop().
   * @default Autostart.Auto
   */
  autostart: Autostart;
  /**
   * Require explicit user confirmation before the session is shared with an
   * agent: assist starts and opens the socket as usual, but no replay data
   * (and no call, remote control or canvas stream) goes through it until the
   * user approves the confirmation popup, which is shown as soon as the first
   * agent connects. Session metadata updates (userID, metadata, page title,
   * tab activity) keep flowing so the live-session list stays accurate. The
   * approval is remembered per-tab (sessionStorage) until stop() is called.
   * @default false
   */
  requestConfirm: boolean;
  supportTeamId?: string;
}

enum CallingState {
  Requesting,
  True,
  False,
}

type OptionalCallback = (() => Record<string, unknown>) | void;
type Agent = {
  onDisconnect?: OptionalCallback;
  onControlReleased?: OptionalCallback;
  agentInfo: AgentInfo | undefined;
  //
};

export default class Assist {
  readonly version = pkgVersion;

  private socket: Socket | null = null;
  private calls: Map<string, RTCPeerConnection> = new Map();
  private canvasPeers: Map<string, RTCPeerConnection> = new Map();
  private canvasNodeCheckers: Map<number, any> = new Map();
  private assistDemandedRestart = false;
  private userStopped = false;
  private pendingStart: (() => void) | null = null;
  private titleNode: HTMLTitleElement | null = null;
  private titleObserver: MutationObserver | null = null;
  private callingState: CallingState = CallingState.False;
  private remoteControl: RemoteControl | null = null;
  private peerReconnectTimeout: ReturnType<typeof setTimeout> | null = null;
  private socketReconnectTimeout: ReturnType<typeof setTimeout> | null = null;
  private socketStableTimeout: ReturnType<typeof setTimeout> | null = null;
  private socketReconnectAttempts = 0;
  private agents: Record<string, Agent> = {};
  private config: RTCIceServer[] | undefined;
  private sessionConfirmed = false;
  private sessionConfirmWindow: ConfirmWindow | null = null;
  private sessionAuthorizationPending = false;
  private readonly supportConsentTokens = new Map<string, { permission: SupportConsentPermission; consentToken: string }>();
  private readonly supportConsentAckWaiters = new Map<string, { resolve: (accepted: boolean) => void; timer: ReturnType<typeof setTimeout> }>();
  private readonly rejectedSupportConsentAgents = new Set<string>();
  private supportConsentRefreshTimer: ReturnType<typeof setInterval> | null = null;
  private readonly options: Options;
  private readonly canvasMap: Map<number, Canvas> = new Map();
  private iceCandidatesBuffer: Map<string, RTCIceCandidateInit[]> = new Map();
  private tabBus: BroadcastChannel | null = null;
  private tabState = {
    rcActive: undefined,
    isCallActive: false,
    agentIds: [] as string[],
  };

  constructor(
    private readonly app: App,
    options?: Partial<Options>,
    private readonly noSecureMode: boolean = false,
  ) {
    // @ts-ignore
    window.__OR_ASSIST_VERSION = this.version;
    this.options = Object.assign(
      {
        session_calling_peer_key: "__openreplay_calling_peer",
        session_control_peer_key: "__openreplay_control_peer",
        config: null,
        serverURL: null,
        onCallStart: () => {},
        onAgentConnect: () => {},
        onRemoteControlStart: () => {},
        onDragCamera: () => {},
        callConfirm: {},
        controlConfirm: {}, // TODO: clear options passing/merging/overwriting
        recordingConfirm: {},
        sessionConfirm: {},
        requestConfirm: false,
        socketHost: "",
        compressionEnabled: false,
        compressionMinBatchSize: 5000,
        agentShortNames: false,
        ignoreAnonymous: false,
        autostart: Autostart.Auto,
      },
      options,
    );

    if (this.app.options.assistSocketHost) {
      this.options.socketHost = this.app.options.assistSocketHost;
    }

    if (this.options.requestConfirm) {
      this.sessionConfirmed = sessionStorage.getItem(SS_CONFIRM_KEY) === "1";
    }

    if (document.hidden !== undefined) {
      const sendActivityState = (): void =>
        this.emit("UPDATE_SESSION", { active: !document.hidden });
      app.attachEventListener(
        document,
        "visibilitychange",
        sendActivityState,
        false,
        false,
      );
    }
    this.tabBus =
      "BroadcastChannel" in window ? new BroadcastChannel("or-assist") : null;
    this.tabBus?.addEventListener("message", this.handleTabStateMessage);

    this.titleNode = document.querySelector("title");
    this.titleObserver = this.titleNode
      ? new MutationObserver(() => {
          this.emit("UPDATE_SESSION", { pageTitle: document.title });
        })
      : null;
    app.attachStartCallback(() => {
      if (this.assistDemandedRestart || this.userStopped) {
        return;
      }
      // autostart gate: disabled never auto-connects, continuation only when
      // start() was called earlier this browser session
      if (!this.shouldAutoStart()) {
        return;
      }
      // postpone start until a userID is attached to the session
      if (this.options.ignoreAnonymous && !this.app.getSessionInfo().userID) {
        this.pendingStart = this.beginAssist;
        return;
      }
      this.beginAssist();
    });
    app.attachStopCallback(() => {
      if (this.assistDemandedRestart) {
        return;
      }
      this.clean();
      // tracker stop => kill the connection completely; a genuine tracker
      // restart must reconnect with a fresh socket (new session/tab identity)
      // via onStart, not reuse this one.
      this.socket = null;
      this.titleObserver?.disconnect();
    });
    app.attachCommitCallback((messages) => {
      if (this.agentsConnected && this.sessionApproved) {
        const batchSize = messages.length;
        // @ts-ignore No need in statistics messages. TODO proper filter
        if (
          batchSize === 2 &&
          // @ts-ignore No need in statistics messages. TODO proper filter
          messages[0]._id === 0 &&
          // @ts-ignore No need in statistics messages. TODO proper filter
          messages[1]._id === 49
        ) {
          return;
        }
        if (
          batchSize > this.options.compressionMinBatchSize &&
          this.options.compressionEnabled
        ) {
          const toSend: any[] = [];
          if (batchSize > 10000) {
            const middle = Math.floor(batchSize / 2);
            const firstHalf = messages.slice(0, middle);
            const secondHalf = messages.slice(middle);

            toSend.push(firstHalf);
            toSend.push(secondHalf);
          } else {
            toSend.push(messages);
          }
          toSend.forEach((batch) => {
            const str = JSON.stringify(batch);
            const byteArr = textEncoder.encode(str);
            gzip(byteArr, { mtime: 0 }, (err, result) => {
              if (err) {
                this.emit("messages", batch);
              } else {
                this.emit("messages_gz", result);
              }
            });
          });
        } else {
          this.emit("messages", messages);
        }
      }
    });
    app.session.attachUpdateCallback((sessInfo) => {
      // ignoreAnonymous: fire the postponed start once a userID arrives
      if (this.pendingStart && sessInfo.userID) {
        const begin = this.pendingStart;
        this.pendingStart = null;
        begin();
      }
      this.emit("UPDATE_SESSION", sessInfo);
    });
  }

  /** Connects assist and wires up the title/cross-tab state watchers. */
  private beginAssist = () => {
    this.onStart();
    this.publishState({ type: "assist_state_check" });
    if (this.titleObserver && this.titleNode) {
      this.titleObserver.observe(this.titleNode, { childList: true });
    }
  };

  private get continuationEnabled(): boolean {
    return this.options.autostart === Autostart.Continuation;
  }

  /** Whether assist should connect automatically on tracker start. */
  private shouldAutoStart(): boolean {
    switch (this.options.autostart) {
      case Autostart.Disabled:
        return false;
      case Autostart.Continuation:
        return sessionStorage.getItem(SS_CONTINUE_KEY) === "1";
      case Autostart.Auto:
      default:
        return true;
    }
  }

  /**
   * Stops assist: disconnects the socket and cleans up all connections.
   * Assist won't restart automatically on the next tracker start until
   * start() is called. In Autostart.Continuation mode this also clears the
   * persisted flag, so a reload won't auto-continue.
   */
  public stop = () => {
    this.userStopped = true;
    this.pendingStart = null;
    if (this.continuationEnabled) {
      sessionStorage.removeItem(SS_CONTINUE_KEY);
    }
    if (this.options.requestConfirm) {
      // explicit stop revokes the approval; next start re-prompts
      sessionStorage.removeItem(SS_CONFIRM_KEY);
      this.sessionConfirmed = false;
    }
    for (const [key, grant] of this.supportConsentTokens) {
      const agentId = key.slice(0, key.lastIndexOf(":"));
      this.emit("support_consent_revoked", {
        agentId,
        permission: grant.permission,
      }, true);
    }
    this.supportConsentTokens.clear();
    this.rejectedSupportConsentAgents.clear();
    this.clean();
  }

  /** Revoke a backend-persisted ShahrMan grant immediately for this tab. */
  public revokeSupportConsent = (agentId: string, permission: SupportConsentPermission) => {
    const key = `${agentId}:${permission}`;
    this.supportConsentTokens.delete(key);
    this.rejectedSupportConsentAgents.add(key);
    this.emit("support_consent_revoked", { agentId, permission }, true);
    if (permission === "control") {
      this.remoteControl?.releaseControl();
      return;
    }
    if (permission === "view") {
      this.remoteControl?.releaseControl();
      this.stop();
    }
  };

  /**
   * (Re)starts assist. No-op if the tracker itself isn't active yet (assist
   * will start together with the tracker). Reuses the existing socket (and
   * its handlers) when possible instead of re-running onStart, to avoid
   * duplicating node/socket callbacks. In Autostart.Continuation mode it
   * persists a flag so assist auto-continues across page reloads.
   */
  public start = () => {
    this.userStopped = false;
    // an explicit start supersedes any ignoreAnonymous postponement
    this.pendingStart = null;
    if (this.continuationEnabled) {
      sessionStorage.setItem(SS_CONTINUE_KEY, "1");
    }
    if (!this.app.active()) {
      return;
    }
    if (this.socket) {
      this.socket.connect();
      return;
    }
    this.beginAssist();
  }

  private emit(ev: string, args?: any, force = false): void {
    // requestConfirm mode: no replay/media data leaves the socket until the
    // user approves. Session metadata and the confirmation handshake still go
    // out, so the live-session list keeps receiving updates while waiting.
    if (
      !force &&
      !this.sessionApproved &&
      !PRE_CONFIRM_ALLOWED_EVENTS.has(ev)
    ) {
      return;
    }
    this.socket &&
      this.socket.emit(ev, {
        meta: { tabId: this.app.getTabId() },
        data: args,
      });
  }

  /**
   * False only in requestConfirm mode while the user hasn't approved yet.
   * Gates replay data, calls, remote control and canvas streams.
   */
  private get sessionApproved(): boolean {
    return !this.options.requestConfirm || this.sessionConfirmed;
  }

  /**
   * requestConfirm mode: shows the confirmation popup (once) and tells the
   * connected agents the session is waiting for the user's approval.
   */
  private requestSessionConfirm = async (agentInfo?: AgentInfo) => {
    if (this.sessionApproved) {
      return;
    }
    // let every agent (including ones connecting while the popup is already
    // shown) know the session is waiting for user confirmation
    this.emit("session_confirm_pending", undefined, true);
    if (this.sessionConfirmWindow || this.sessionAuthorizationPending) {
      return;
    }
    const provider = this.options.supportConsentProvider;
    if (provider && !this.rejectedSupportConsentAgents.has(`${String(agentInfo?.id || "")}:view`)) {
      this.sessionAuthorizationPending = true;
      try {
        const request = this.createConsentRequest("view", agentInfo);
        const grant = request.projectKey && request.sessionId && request.userId && request.agentId
          ? await provider(request)
          : { allowed: false };
        if (grant.allowed && this.isUsableConsentGrant(grant) &&
            await this.sendSupportConsentGrant(String(agentInfo?.id || ""), "view", grant.consentToken!)) {
          this.sessionConfirmed = true;
          sessionStorage.setItem(SS_CONFIRM_KEY, "1");
          this.supportConsentTokens.set(`${String(agentInfo?.id || "")}:view`, {
            permission: "view",
            consentToken: grant.consentToken!,
          });
          this.emit("session_confirm_accepted", {
            agentId: String(agentInfo?.id || ""),
            source: "backend-consent",
          }, true);
          try {
            this.options.onSessionConfirmApprove?.({
              ...(agentInfo || {}),
              __supportConsentSource: "backend-consent",
            });
          } catch (e) {
            this.app.debug.error(e);
          }
          this.restartTracking(() =>
            this.remoteControl?.reconnect(Object.keys(this.agents)),
          );
          return;
        }
      } catch (e) {
        this.app.debug.warn("ShahrMan view consent authorization failed", e);
      } finally {
        this.sessionAuthorizationPending = false;
      }
    }
    if (provider) {
      this.emit("session_confirm_rejected", { agentId: String(agentInfo?.id || ""), source: "backend-consent" }, true);
      try {
        this.options.onSessionConfirmDeny?.(agentInfo || {});
      } catch (e) {
        this.app.debug.error(e);
      }
      return;
    }
    this.sessionConfirmWindow = new ConfirmWindow(
      sessionConfirmDefault(this.options.sessionConfirm),
    );
    this.playNotificationSound();
    this.sessionConfirmWindow
      .mount()
      .then((answer) => this.answerSessionConfirm(answer, agentInfo))
      .catch(() => {}); // window removed without an answer
  };

  private createConsentRequest(permission: SupportConsentPermission, agentInfo?: AgentInfo): SupportConsentRequest {
    const info = this.app.getSessionInfo() as Record<string, unknown>;
    return {
      projectKey: String(this.app.getProjectKey?.() || info.projectKey || ""),
      sessionId: String(this.app.getSessionID?.() || info.sessionID || ""),
      userId: String(info.userID || ""),
      agentId: String(agentInfo?.id || ""),
      supportTeamId: this.options.supportTeamId,
      agentName: typeof agentInfo?.name === "string" ? agentInfo.name : undefined,
      agentEmail: typeof agentInfo?.email === "string" ? agentInfo.email : undefined,
      permission,
    };
  }

  private consentTokenId(token: string): string | null {
    try {
      const payload = token.split(".")[1];
      if (!payload) return null;
      const decoded = JSON.parse(atob(payload.replace(/-/g, "+").replace(/_/g, "/")));
      return typeof decoded.jti === "string" ? decoded.jti : null;
    } catch {
      return null;
    }
  }

  private sendSupportConsentGrant(
    agentId: string,
    permission: SupportConsentPermission,
    consentToken: string,
  ): Promise<boolean> {
    const tokenId = this.consentTokenId(consentToken);
    if (!tokenId || !this.socket?.connected) return Promise.resolve(false);
    return new Promise((resolve) => {
      const timer = setTimeout(() => {
        this.supportConsentAckWaiters.delete(tokenId);
        resolve(false);
      }, 5000);
      this.supportConsentAckWaiters.set(tokenId, { resolve, timer });
      this.socket!.emit("support_consent_granted", {
        meta: { tabId: this.app.getTabId() },
        data: { agentId, permission, consentToken },
      });
    });
  }

  private settleSupportConsentGrant(tokenId: string | undefined, accepted: boolean) {
    if (!tokenId) return;
    const waiter = this.supportConsentAckWaiters.get(tokenId);
    if (!waiter) return;
    clearTimeout(waiter.timer);
    this.supportConsentAckWaiters.delete(tokenId);
    waiter.resolve(accepted);
  }

  private async authorizeNewAgent(agentSocketId: string, agentInfo: AgentInfo) {
    const provider = this.options.supportConsentProvider;
    if (!provider) {
      this.restartTracking(() => this.remoteControl?.reconnect([agentSocketId]));
      return;
    }
    const request = this.createConsentRequest("view", agentInfo);
    try {
      const grant = request.projectKey && request.sessionId && request.userId && request.agentId
        ? await provider(request)
        : { allowed: false };
      if (grant.allowed && this.isUsableConsentGrant(grant) &&
          await this.sendSupportConsentGrant(request.agentId, "view", grant.consentToken!)) {
        this.sessionConfirmed = true;
        sessionStorage.setItem(SS_CONFIRM_KEY, "1");
        this.rejectedSupportConsentAgents.delete(`${request.agentId}:view`);
        this.supportConsentTokens.set(`${request.agentId}:view`, {
          permission: "view",
          consentToken: grant.consentToken!,
        });
        this.emit("session_confirm_accepted", {
          agentId: request.agentId,
          source: "backend-consent",
        }, true);
        this.restartTracking(() => this.remoteControl?.reconnect([agentSocketId]));
        return;
      }
    } catch (e) {
      this.app.debug.warn("ShahrMan reconnect consent authorization failed", e);
    }
    this.rejectedSupportConsentAgents.add(`${request.agentId}:view`);
    this.sessionConfirmed = false;
    sessionStorage.removeItem(SS_CONFIRM_KEY);
    this.requestSessionConfirm(agentInfo);
  }

  private async refreshSupportConsentTokens() {
    const provider = this.options.supportConsentProvider;
    if (!provider || !this.socket?.connected) return;
    for (const [key] of [...this.supportConsentTokens]) {
      const split = key.lastIndexOf(":");
      const agentId = key.slice(0, split);
      const permission = key.slice(split + 1) as SupportConsentPermission;
      const agentInfo = Object.values(this.agents).find(
        (agent) => String(agent.agentInfo?.id || "") === agentId,
      )?.agentInfo;
      if (!agentInfo) continue;
      try {
        const request = this.createConsentRequest(permission, agentInfo);
        const grant = request.projectKey && request.sessionId && request.userId
          ? await provider(request)
          : { allowed: false };
        if (grant.allowed && this.isUsableConsentGrant(grant) &&
            await this.sendSupportConsentGrant(agentId, permission, grant.consentToken!)) {
          this.supportConsentTokens.set(key, {
            permission,
            consentToken: grant.consentToken!,
          });
          continue;
        }
      } catch (e) {
        this.app.debug.warn("ShahrMan consent refresh failed", e);
      }
      this.supportConsentTokens.delete(key);
      this.emit("support_consent_revoked", { agentId, permission }, true);
      this.rejectedSupportConsentAgents.add(`${agentId}:${permission}`);
      if (permission === "control") this.remoteControl?.releaseControl();
      else if (permission === "view") {
        this.sessionConfirmed = false;
        sessionStorage.removeItem(SS_CONFIRM_KEY);
        this.requestSessionConfirm(agentInfo);
      } else {
        const peer = Object.keys(this.agents).find(
          (id) => String(this.agents[id]?.agentInfo?.id || "") === agentId,
        );
        if (peer) this.calls.get(peer)?.close();
      }
    }
  }

  private isUsableConsentGrant(grant: SupportConsentResult): boolean {
    if (!grant.consentToken || grant.consentToken.length > 8192 || grant.consentToken.split(".").length !== 3) return false;
    if (!grant.expiresAt) return false;
    const expiry = Date.parse(grant.expiresAt);
    return Number.isFinite(expiry) && expiry > Date.now();
  }

  private answerSessionConfirm = (
    answer: boolean,
    agentInfo?: AgentInfo,
    fromAnotherTab = false,
  ) => {
    this.closeSessionConfirmWindow();
    if (answer) {
      if (this.sessionConfirmed) {
        return;
      }
      this.sessionConfirmed = true;
      sessionStorage.setItem(SS_CONFIRM_KEY, "1");
      this.emit("session_confirm_accepted", {
        agentId: String(agentInfo?.id || ""),
        source: "user-confirmation",
      }, true);
      try {
        this.options.onSessionConfirmApprove?.(agentInfo || {});
      } catch (e) {
        this.app.debug.error(e);
      }
      // everything before the approval was suppressed; restart tracking so
      // the agents receive a full snapshot
      this.restartTracking(() =>
        this.remoteControl?.reconnect(Object.keys(this.agents)),
      );
    } else {
      this.emit("session_confirm_rejected", undefined, true);
      try {
        this.options.onSessionConfirmDeny?.(agentInfo || {});
      } catch (e) {
        this.app.debug.error(e);
      }
    }
    if (!fromAnotherTab) {
      this.publishState({
        type: "assist_state",
        update: "confirm",
        confirmAnswer: answer,
      });
      if (answer) {
        // the check sent at start was answered while this tab still discarded
        // call/RC state; ask again now that mirroring is allowed
        this.publishState({ type: "assist_state_check" });
      }
    }
  };

  private closeSessionConfirmWindow = () => {
    this.sessionConfirmWindow?.remove();
    this.sessionConfirmWindow = null;
  };

  private static readonly MAX_SOCKET_RECONNECT_ATTEMPTS = 5;
  private static readonly SOCKET_STABLE_MS = 10000;

  /** `connect` alone proves nothing: the server refuses only after accepting */
  private armSocketStableReset = () => {
    this.clearSocketStableReset();
    this.socketStableTimeout = setTimeout(() => {
      this.socketStableTimeout = null;
      this.socketReconnectAttempts = 0;
    }, Assist.SOCKET_STABLE_MS);
  };

  private clearSocketStableReset = () => {
    if (this.socketStableTimeout) {
      clearTimeout(this.socketStableTimeout);
      this.socketStableTimeout = null;
    }
  };

  private scheduleSocketReconnect = () => {
    if (
      this.userStopped ||
      this.socketReconnectAttempts >= Assist.MAX_SOCKET_RECONNECT_ATTEMPTS
    ) {
      this.app.debug.warn("Assist: giving up on reconnecting the socket");
      return;
    }
    if (this.socketReconnectTimeout) {
      clearTimeout(this.socketReconnectTimeout);
    }
    const delay = Math.min(1000 * 2 ** this.socketReconnectAttempts, 10000);
    this.socketReconnectAttempts++;
    this.socketReconnectTimeout = setTimeout(() => {
      this.socketReconnectTimeout = null;
      if (this.userStopped || !this.socket || this.socket.connected) {
        return;
      }
      this.socket.connect();
    }, delay);
  };

  /** socket reconnected with agents already watching: register, resend snapshot */
  private registerConnectedAgents = (
    connected: { socketId: string; agentInfo?: AgentInfo }[],
  ) => {
    if (connected.length === 0) {
      return;
    }
    this.cleanCanvasConnections();
    connected.forEach(({ socketId, agentInfo }) => {
      const known = this.agents[socketId];
      this.agents[socketId] = {
        ...known,
        agentInfo: agentInfo ?? known?.agentInfo,
        onDisconnect: known
          ? known.onDisconnect
          : this.options.onAgentConnect?.(agentInfo),
      };
    });
    if (!this.sessionApproved) {
      // restart (and snapshot) happens on approval instead
      this.requestSessionConfirm(connected[0].agentInfo);
      return;
    }
    this.restartTracking(() =>
      this.remoteControl?.reconnect(Object.keys(this.agents)),
    );
  };

  private restartInProgress = false;
  private pendingRestartCallbacks: (() => void)[] = [];

  /**
   * Restarts the tracker app so agents receive a full DOM snapshot.
   * Requests arriving while a restart is in flight (e.g. a second agent
   * connecting during the stop phase, when app.active() is false) don't
   * start another one — their callbacks run when the current restart ends.
   */
  private restartTracking(onRestarted?: () => void) {
    if (this.restartInProgress) {
      if (onRestarted) {
        this.pendingRestartCallbacks.push(onRestarted);
      }
      return;
    }
    if (!this.app.active()) {
      return;
    }
    this.restartInProgress = true;
    if (onRestarted) {
      this.pendingRestartCallbacks.push(onRestarted);
    }
    const finish = () => {
      this.restartInProgress = false;
      const callbacks = this.pendingRestartCallbacks;
      this.pendingRestartCallbacks = [];
      return callbacks;
    };
    this.assistDemandedRestart = true;
    try {
      this.app.stop(false);
      this.app.clearBuffers();
    } catch (e) {
      // a throwing stop must not leave restartInProgress set forever
      this.assistDemandedRestart = false;
      finish();
      this.app.debug.error(e);
      return;
    }
    this.app.waitStatus(0).then(() => {
      this.app.allowAppStart();
      setTimeout(() => {
        this.app
          .start()
          .then(() => {
            this.assistDemandedRestart = false;
          })
          .then(() => {
            finish().forEach((cb) => {
              try {
                cb();
              } catch (e) {
                this.app.debug.error(e);
              }
            });
          })
          .catch((e) => {
            this.assistDemandedRestart = false;
            finish();
            this.app.debug.error(e);
          });
      }, 100);
    });
  }

  private get agentsConnected(): boolean {
    return Object.keys(this.agents).length > 0;
  }

  private readonly setCallingState = (newState: CallingState): void => {
    this.callingState = newState;
  };
  private getHost(): string {
    if (this.options.socketHost) {
      return this.options.socketHost;
    }
    if (this.options.serverURL) {
      return new URL(this.options.serverURL).host;
    }
    return this.app.getHost();
  }
  private getBasePrefixUrl(): string {
    if (this.options.serverURL) {
      return new URL(this.options.serverURL).pathname;
    }
    return "";
  }

  callUI: CallWindow | null = null;
  annot: AnnotationCanvas | null = null;
  private onStart() {
    const app = this.app;
    const sessionId = app.getSessionID();
    // TODO: encapsulate
    let callConfirmWindow: ConfirmWindow | null = null;
    let callConfirmAnswer: Promise<boolean> | null = null;
    let callEndCallback: ReturnType<StartEndCallback> | null = null;

    if (!sessionId) {
      return app.debug.error("No session ID");
    }
    const peerID = `${app.getProjectKey()}-${sessionId}-${this.app.getTabId()}`;

    // SocketIO
    const socket = (this.socket = connect(this.getHost(), {
      path: this.getBasePrefixUrl() + "/ws-assist/socket",
      query: {
        peerId: peerID,
        identity: "session",
        tabId: this.app.getTabId(),
        sessionInfo: JSON.stringify({
          pageTitle: document.title,
          active: true,
          assistOnly: this.app.socketMode,
          ...this.app.getSessionInfo(),
        }),
      },
      extraHeaders: {
        sessionId,
      },
      transports: ["websocket"],
      withCredentials: true,
      reconnection: true,
      reconnectionAttempts: 30,
      reconnectionDelay: 1000,
      reconnectionDelayMax: 25000,
      randomizationFactor: 0.5,
    }));
    socket.onAny((...args) => {
      if (args[0] === "messages" || args[0] === "UPDATE_SESSION" || args[0] === "support_consent_granted") {
        return;
      }
      if (args[0] !== "webrtc_call_ice_candidate") {
        app.debug.log("Socket:", ...args);
      }
    });
    socket.on("close", (e) => {
      app.debug.warn("Socket closed:", e);
    });

    socket.on("connect", () => {
      this.armSocketStableReset();
      void this.refreshSupportConsentTokens();
      if (!this.supportConsentRefreshTimer && this.options.supportConsentProvider) {
        this.supportConsentRefreshTimer = setInterval(() => {
          void this.refreshSupportConsentTokens();
        }, 30_000);
      }
    });

    socket.on("disconnect", () => {
      this.clearSocketStableReset();
      if (this.supportConsentRefreshTimer) clearInterval(this.supportConsentRefreshTimer);
      this.supportConsentRefreshTimer = null;
    });

    socket.on("support_consent_verified", (data?: { tokenId?: string }) => {
      this.settleSupportConsentGrant(data?.tokenId, true);
    });

    socket.on("support_consent_denied", (data?: { agentId?: string; permission?: SupportConsentPermission; tokenId?: string }) => {
      this.settleSupportConsentGrant(data?.tokenId, false);
      const agentId = String(data?.agentId || "");
      const permission = data?.permission;
      if (!agentId || !permission) return;
      this.rejectedSupportConsentAgents.add(`${agentId}:${permission}`);
      this.supportConsentTokens.delete(`${agentId}:${permission}`);
      if (permission === "view") {
        sessionStorage.removeItem(SS_CONFIRM_KEY);
        this.sessionConfirmed = false;
        const agent = Object.values(this.agents).find((item) => String(item.agentInfo?.id || "") === agentId);
        this.requestSessionConfirm(agent?.agentInfo);
      } else if (permission === "control") {
        this.remoteControl?.releaseControl();
      } else if (permission === "call") {
        const peer = Object.keys(this.agents).find((id) => String(this.agents[id]?.agentInfo?.id || "") === agentId);
        peer && this.calls.get(peer)?.close();
      }
    });

    // stale socket with our tabId still in the room (page reload); socket.io
    // never auto-reconnects after a server-side disconnect
    socket.on("SESSION_ALREADY_CONNECTED", () => {
      this.clearSocketStableReset();
      this.scheduleSocketReconnect();
    });

    const onGrand = (id: string, backendConsent = false) => {
      if (!this.callUI) {
        this.callUI = new CallWindow(app.debug.error, this.options.callUITemplate, this.options.agentShortNames);
      }
      if (this.remoteControl) {
        this.callUI?.showRemoteControl(this.remoteControl.releaseControl);
      }
      this.agents[id] = {
        ...this.agents[id],
        onControlReleased: this.options.onRemoteControlStart(
          backendConsent
            ? { ...this.agents[id]?.agentInfo, __supportConsentSource: "backend-consent" }
            : this.agents[id]?.agentInfo,
        ),
      };
      this.annot = new AnnotationCanvas();
      this.annot.mount();
      return callingAgents.get(id);
    };
    const onRelease = (id?: string | null, isDenied?: boolean) => {
      if (id) {
        // agent may already be gone while RemoteControl still holds its id
        const agent = this.agents[id];
        const cb = agent?.onControlReleased;
        if (agent) {
          delete agent.onControlReleased;
        }
        typeof cb === "function" && cb();
        this.emit("control_rejected", id);
        const agentId = String(agent?.agentInfo?.id || "");
        this.supportConsentTokens.delete(`${agentId}:control`);
        this.emit("support_consent_revoked", { agentId, permission: "control" }, true);
      }
      if (this.annot != null) {
        this.annot.remove();
        this.annot = null;
      }
      this.callUI?.hideRemoteControl();
      if (this.callingState !== CallingState.True) {
        this.callUI?.remove();
        this.callUI = null;
      }
      if (isDenied) {
        const info = id ? this.agents[id]?.agentInfo : {};
        this.options.onRemoteControlDeny?.(info || {});
      }
    };

    this.remoteControl = new RemoteControl(
      this.options,
      (id, consentToken) => {
        const name = onGrand(id, Boolean(consentToken));
        const agentId = String(this.agents[id]?.agentInfo?.id || "");
        if (consentToken) {
          this.supportConsentTokens.set(`${agentId}:control`, {
            permission: "control",
            consentToken,
          });
        } else {
          this.emit("support_manual_consent_granted", {
            agentId,
            agentSocketId: id,
            permission: "control",
          }, true);
        }
        return name;
      },
      onRelease,
      (id) => this.emit("control_busy", id),
      (activeId?: string) =>
        this.publishState({
          type: "assist_state",
          update: "rc",
          rcActive: activeId,
        }),
      async (id) => {
        const provider = this.options.supportConsentProvider;
        const agent = this.agents[id]?.agentInfo;
        if (!provider || !agent || this.rejectedSupportConsentAgents.has(`${String(agent.id)}:control`)) return null;
        try {
          const request = this.createConsentRequest("control", agent);
          if (!request.projectKey || !request.sessionId || !request.userId || !request.agentId) return null;
          const grant = await provider(request);
          if (!grant.allowed || !this.isUsableConsentGrant(grant)) return null;
          return await this.sendSupportConsentGrant(request.agentId, "control", grant.consentToken!)
            ? grant.consentToken!
            : null;
        } catch (e) {
          this.app.debug.warn("ShahrMan control consent authorization failed", e);
          return null;
        }
      },
    );

    const onAcceptRecording = () => {
      socket.emit("recording_accepted");
    };
    const onRejectRecording = (agentData: AgentInfo) => {
      socket.emit("recording_rejected");

      this.options.onRecordingDeny?.(agentData || {});
    };
    const recordingState = new ScreenRecordingState(
      this.options.recordingConfirm,
    );

    function processEvent(
      agentId: string,
      event: { meta: { tabId: string }; data?: any },
      callback?: (id: string, data: any) => void,
    ) {
      if (app.getTabId() === event.meta.tabId) {
        return callback?.(agentId, event.data);
      }
    }
    if (this.remoteControl !== null) {
      socket.on("request_control", (agentId, dataObj) => {
        if (!this.sessionApproved) return;
        processEvent(agentId, dataObj, this.remoteControl?.requestControl);
      });
      socket.on("release_control", (agentId, dataObj) => {
        processEvent(agentId, dataObj, (_, data) =>
          this.remoteControl?.releaseControl(data),
        );
      });
      socket.on("scroll", (id, event) =>
        processEvent(id, event, this.remoteControl?.scroll),
      );
      socket.on("click", (id, event) =>
        processEvent(id, event, this.remoteControl?.click),
      );
      socket.on("move", (id, event) =>
        processEvent(id, event, this.remoteControl?.move),
      );
      socket.on("startDrag", (id, event) =>
        processEvent(id, event, this.remoteControl?.startDrag),
      );
      socket.on("drag", (id, event) =>
        processEvent(id, event, this.remoteControl?.drag),
      );
      socket.on("stopDrag", (id, event) =>
        processEvent(id, event, this.remoteControl?.stopDrag),
      );
      socket.on("focus", (id, event) =>
        processEvent(id, event, (clientID, nodeID) => {
          const el = app.nodes.getNode(nodeID);
          if (el instanceof HTMLElement && this.remoteControl) {
            this.remoteControl.focus(clientID, el);
          }
        }),
      );
      socket.on("input", (id, event) =>
        processEvent(id, event, this.remoteControl?.input),
      );
      socket.on("select", (id, event) =>
        processEvent(id, event, this.remoteControl?.select),
      );
    }

    // TODO: restrict by id
    socket.on("moveAnnotation", (id, event) =>
      processEvent(id, event, (_, d) => this.annot && this.annot.move(d)),
    );
    socket.on("startAnnotation", (id, event) =>
      processEvent(id, event, (_, d) => this.annot?.start(d)),
    );
    socket.on("stopAnnotation", (id, event) =>
      processEvent(id, event, this.annot?.stop),
    );

    socket.on("WEBRTC_CONFIG", (config: string) => {
      if (config) {
        this.config = JSON.parse(config);
      }
    });

    socket.on("NEW_AGENT", (id: string, info: AgentInfo) => {
      this.cleanCanvasConnections();
      this.agents[id] = {
        onDisconnect: this.options.onAgentConnect?.(info),
        agentInfo: info, // TODO ?
      };
      if (!this.sessionApproved) {
        // nothing goes out until the user approves; the restart (and full
        // snapshot) happens on approval instead
        this.requestSessionConfirm(info);
        return;
      }
      void this.authorizeNewAgent(id, info);
    });

    socket.on("AGENTS_INFO_CONNECTED", (agentsInfo: AgentInfo[]) => {
      this.registerConnectedAgents(
        (agentsInfo || [])
          .filter((agentInfo) => agentInfo?.socketId)
          .map((agentInfo) => ({
            socketId: agentInfo.socketId as string,
            agentInfo,
          })),
      );
    });

    // servers without AGENTS_INFO_CONNECTED send socket ids only; deferred a
    // tick so the richer event wins where both are sent
    socket.on("AGENTS_CONNECTED", (ids: string[]) => {
      const announced = ids || [];
      setTimeout(() => {
        const unknown = announced.filter((id) => id && !this.agents[id]);
        if (unknown.length === 0) return;
        this.registerConnectedAgents(
          unknown.map((socketId) => ({ socketId })),
        );
      }, 0);
    });

    socket.on("AGENT_DISCONNECTED", (id) => {
      this.remoteControl?.releaseControl();

      this.agents[id]?.onDisconnect?.();
      delete this.agents[id];

      this.calls.forEach((pc) => pc.close());
      this.calls.clear();

      recordingState.stopAgentRecording(id);
      endAgentCall({ socketId: id });
      if (!this.agentsConnected) {
        // no one left waiting for an answer
        this.closeSessionConfirmWindow();
      }
    });

    socket.on("NO_AGENT", () => {
      // before the agents wipe: onRelease needs the agent to run its callback
      this.remoteControl?.releaseControl();
      Object.values(this.agents).forEach((a) => a.onDisconnect?.());
      this.cleanCanvasConnections();
      this.agents = {};
      if (recordingState.isActive) recordingState.stopRecording();
      if (this.callingState !== CallingState.False || this.calls.size > 0) {
        handleCallEnd();
      }
      this.closeSessionConfirmWindow();
    });

    socket.on("call_end", (socketId, msg) => {
      if (!callingAgents.has(socketId) || !msg) {
        app.debug.warn("Received call_end from unknown agent", socketId);
        return;
      }
      const { data: callId } = msg;

      endAgentCall({ socketId, callId });
    });

    socket.on("_agent_name", (id, info) => {
      if (app.getTabId() !== info.meta.tabId) return;
      const name = info.data;
      callingAgents.set(id, name);
      updateCallerNames();
    });

    socket.on("webrtc_canvas_answer", async (_, data: { answer; id }) => {
      if (!this.sessionApproved) return;
      const pc = this.canvasPeers.get(data.id);
      if (pc) {
        try {
          await pc.setRemoteDescription(new RTCSessionDescription(data.answer));
        } catch (e) {
          app.debug.error("Error adding ICE candidate", e);
        }
      }
    });

    socket.on(
      "webrtc_canvas_ice_candidate",
      async (_, data: { candidate; id }) => {
        if (!this.sessionApproved) return;
        const pc = this.canvasPeers.get(data.id);
        if (pc) {
          try {
            await pc.addIceCandidate(new RTCIceCandidate(data.candidate));
          } catch (e) {
            app.debug.error("Error adding ICE candidate", e);
          }
        } else {
          this.iceCandidatesBuffer.set(
            data.id,
            this.iceCandidatesBuffer.get(data.id)?.concat([data.candidate]) || [
              data.candidate,
            ],
          );
        }
      },
    );

    // If a videofeed arrives, then we show the video in the ui
    socket.on("videofeed", (_, info) => {
      if (app.getTabId() !== info.meta.tabId) return;
      const feedState = info.data;
      this.callUI?.toggleVideoStream(feedState);
    });

    socket.on("request_recording", (id, info) => {
      if (!this.sessionApproved) return;
      if (app.getTabId() !== info.meta.tabId) return;
      const agentData = info.data;
      if (!recordingState.isActive) {
        this.options.onRecordingRequest?.(JSON.parse(agentData));
        recordingState.requestRecording(id, onAcceptRecording, () =>
          onRejectRecording(agentData),
        );
      } else {
        this.emit("recording_busy");
      }
    });
    socket.on("stop_recording", (id, info) => {
      if (app.getTabId() !== info.meta.tabId) return;
      if (recordingState.isActive) {
        recordingState.stopAgentRecording(id);
      }
    });

    socket.on(
      "webrtc_call_offer",
      async (_, data: { from: string; offer: RTCSessionDescriptionInit }) => {
        if (!this.sessionApproved) return;
        if (!this.calls.has(data.from)) {
          await handleIncomingCallOffer(data.from, data.offer);
        }
      },
    );

    socket.on(
      "webrtc_call_ice_candidate",
      async (_, data: { from: string; candidate: RTCIceCandidateInit }) => {
        if (!this.sessionApproved) return;
        const pc = this.calls.get(data.from);
        if (pc) {
          try {
            await pc.addIceCandidate(new RTCIceCandidate(data.candidate));
          } catch (e) {
            app.debug.error("Error adding ICE candidate", e);
          }
        } else {
          this.iceCandidatesBuffer.set(
            data.from,
            this.iceCandidatesBuffer
              .get(data.from)
              ?.concat([data.candidate]) || [data.candidate],
          );
        }
      },
    );

    const callingAgents: Map<string, string> = new Map(); // !! uses socket.io ID
    // TODO: merge peerId & socket.io id  (simplest way - send peerId with the name)
    const lStreams: Record<string, LocalStream> = {};

    const updateCallerNames = () => {
      this.callUI?.setAssistentName(callingAgents);
    }
    function endAgentCall({
      socketId,
      callId,
    }: {
      socketId: string;
      callId?: string;
    }) {
      callingAgents.delete(socketId);

      if (callingAgents.size === 0) {
        handleCallEnd();
      } else {
        updateCallerNames();
        if (callId) {
          handleCallEndWithAgent(callId);
        }
      }
    }

    const handleCallEndWithAgent = (id: string) => {
      this.calls.get(id)?.close();
      this.calls.delete(id);
    };

    // call end handling
    const handleCallEnd = () => {
      this.calls.forEach((pc) => pc.close());
      this.calls.clear();
      Object.values(lStreams).forEach((stream) => {
        stream.stop();
      });
      Object.keys(lStreams).forEach((peerId: string) => {
        delete lStreams[peerId];
      });
      // UI
      closeCallConfirmWindow();
      if (this.remoteControl?.status === RCStatus.Disabled) {
        this.callUI?.remove();
        this.annot?.remove();
        this.callUI = null;
        this.annot = null;
      } else {
        this.callUI?.hideControls();
      }

      this.emit("UPDATE_SESSION", { agentIds: [], isCallActive: false });
      this.setCallingState(CallingState.False);
      sessionStorage.removeItem(this.options.session_calling_peer_key);

      this.publishState({
        type: "assist_state",
        update: "call",
        isCallActive: false,
        agentIds: [],
      });
      callEndCallback?.();
    };
    const closeCallConfirmWindow = () => {
      if (callConfirmWindow) {
        callConfirmWindow.remove();
        callConfirmWindow = null;
        callConfirmAnswer = null;
      }
    };

    const renegotiateConnection = async ({
      pc,
      from,
    }: {
      pc: RTCPeerConnection;
      from: string;
    }) => {
      try {
        const offer = await pc.createOffer();
        await pc.setLocalDescription(offer);
        this.emit("webrtc_call_offer", { from, offer });
      } catch (error) {
        app.debug.error("Error with renegotiation:", error);
      }
    };

    const handleIncomingCallOffer = async (
      from: string,
      offer: RTCSessionDescriptionInit,
    ) => {
      app.debug.log("handleIncomingCallOffer", from);
      let confirmAnswer: Promise<boolean>;
      const callingPeerIds = JSON.parse(
        sessionStorage.getItem(this.options.session_calling_peer_key) || "[]",
      );
      // if the caller is already in the list, then we immediately accept the call without ui
      if (
        callingPeerIds.includes(from) ||
        this.callingState === CallingState.True
      ) {
        confirmAnswer = Promise.resolve(true);
      } else {
        // set the state to wait for confirmation
        this.setCallingState(CallingState.Requesting);
        // call the call confirmation window
        confirmAnswer = requestCallConfirm(from);
        // sound notification of a call
        this.playNotificationSound();

        // after 30 seconds we drop the call
        setTimeout(() => {
          if (this.callingState !== CallingState.Requesting) {
            return;
          }
          initiateCallEnd();
        }, 30000);
      }

      try {
        // waiting for a decision on accepting the challenge
        const agreed = await confirmAnswer;
        // if rejected, then terminate the call
        if (!agreed) {
          initiateCallEnd();
          this.options.onCallDeny?.();
          return;
        }
        const agentId = String(this.agents[from]?.agentInfo?.id || "");
        if (agentId && !this.supportConsentTokens.has(`${agentId}:call`)) {
          this.emit("support_consent_granted", {
            agentId,
            permission: "call",
            source: "user-confirmation",
          }, true);
        }

        // create a new RTCPeerConnection with ice server config
        const pc = new RTCPeerConnection({
          iceServers: this.config,
        });
        this.calls.set(from, pc);

        if (!this.callUI) {
          this.callUI = new CallWindow(app.debug.error, this.options.callUITemplate, this.options.agentShortNames);
          this.callUI.setVideoToggleCallback((args: { enabled: boolean }) => {
            this.emit("videofeed", { streamId: from, enabled: args.enabled });
          });
        }
        // show buttons in the call window
        this.callUI.showControls(initiateCallEnd);
        if (!this.annot) {
          this.annot = new AnnotationCanvas();
          this.annot.mount();
        }

        // callUI.setLocalStreams(Object.values(lStreams))
        try {
          // if there are no local streams in lStrems then we set
          if (!lStreams[from]) {
            app.debug.log("starting new stream for", from);
            // request a local stream, and set it to lStreams
            lStreams[from] = await RequestLocalStream(
              pc,
              renegotiateConnection.bind(null, { pc, from }),
            );
          }
          // we pass the received tracks to Call ui
          this.callUI.setLocalStreams(Object.values(lStreams));
        } catch (e) {
          app.debug.error("Error requesting local stream", e);
          // if something didn't work out, we terminate the call
          initiateCallEnd();
          this.options.onCallDeny?.();
          return;
        }

        // get all local tracks and add them to RTCPeerConnection
        // When we receive local ice candidates, we emit them via socket
        pc.onicecandidate = (event) => {
          if (event.candidate) {
            socket.emit("webrtc_call_ice_candidate", {
              from,
              candidate: event.candidate,
            });
          }
        };

        // when we get a remote stream, add it to call ui
        pc.ontrack = (event) => {
          const rStream = event.streams[0];
          if (rStream && this.callUI) {
            this.callUI.addRemoteStream(rStream, from);
            const onInteraction = () => {
              this.callUI?.playRemote();
              document.removeEventListener("click", onInteraction);
            };
            document.addEventListener("click", onInteraction);
          }
        };

        // set remote description on incoming request
        await pc.setRemoteDescription(new RTCSessionDescription(offer));
        // create a response to the incoming request
        const answer = await pc.createAnswer();
        // set answer as local description
        await pc.setLocalDescription(answer);
        // set the response as local
        socket.emit("webrtc_call_answer", { from, answer });

        this.applyBufferedIceCandidates(from);

        // If the state changes to an error, we terminate the call
        // pc.onconnectionstatechange = () => {
        //   if (pc.connectionState === 'disconnected' || pc.connectionState === 'failed') {
        //     initiateCallEnd();
        //   }
        // };

        // Update track when local video changes
        lStreams[from].onVideoTrack((vTrack) => {
          const sender = pc.getSenders().find((s) => s.track?.kind === "video");
          if (!sender) {
            app.debug.warn("No video sender found");
            return;
          }
          sender.replaceTrack(vTrack);
        });

        // when everything is set, we change the state to true
        this.setCallingState(CallingState.True);
        if (!callEndCallback) {
          const agentInfo = this.agents[from]?.agentInfo;
          const backendConsent = this.supportConsentTokens.has(
            `${String(agentInfo?.id || "")}:call`,
          );
          callEndCallback = this.options.onCallStart?.(
            backendConsent
              ? { ...agentInfo, __supportConsentSource: "backend-consent" }
              : agentInfo,
          );
        }
        const callingPeerIdsNow = Array.from(this.calls.keys());
        // in session storage we write down everyone with whom the call is established
        sessionStorage.setItem(
          this.options.session_calling_peer_key,
          JSON.stringify(callingPeerIdsNow),
        );
        this.emit("UPDATE_SESSION", {
          agentIds: callingPeerIdsNow,
          isCallActive: true,
        });
        this.publishState({
          type: "assist_state",
          update: "call",
          isCallActive: true,
          agentIds: callingPeerIdsNow,
        });
      } catch (reason) {
        app.debug.log(reason);
      }
    };

    // Functions for requesting confirmation, ending a call, notifying, etc.
    const requestCallConfirm = async (agentSocketId: string): Promise<boolean> => {
      if (callConfirmAnswer) {
        // If confirmation has already been requested
        return callConfirmAnswer;
      }
      const provider = this.options.supportConsentProvider;
      const agentInfo = this.agents[agentSocketId]?.agentInfo;
      if (provider && agentInfo && !this.rejectedSupportConsentAgents.has(`${String(agentInfo.id)}:call`)) {
        try {
          const request = this.createConsentRequest("call", agentInfo);
          if (request.projectKey && request.sessionId && request.userId && request.agentId) {
            const grant = await provider(request);
            if (grant.allowed && this.isUsableConsentGrant(grant) &&
                await this.sendSupportConsentGrant(request.agentId, "call", grant.consentToken!)) {
              this.supportConsentTokens.set(`${request.agentId}:call`, {
                permission: "call",
                consentToken: grant.consentToken!,
              });
              return true;
            }
          }
        } catch (e) {
          this.app.debug.warn("ShahrMan call consent authorization failed", e);
        }
      }
      if (provider) return false;
      callConfirmWindow = new ConfirmWindow(
        callConfirmDefault(
          this.options.callConfirm || {
            text: this.options.confirmText,
            style: this.options.confirmStyle,
          },
        ),
      );
      return (callConfirmAnswer = callConfirmWindow.mount().then((answer) => {
        closeCallConfirmWindow();
        return answer;
      }));
    };

    const initiateCallEnd = () => {
      this.emit("call_end");
      handleCallEnd();
    };

    const startCanvasStream = async (stream: MediaStream, id: number) => {
      // canvas streams go over WebRTC, not this.emit — gate them explicitly;
      // the restart on approval re-triggers the node callbacks
      if (!this.sessionApproved) return;
      for (const agent of Object.values(this.agents)) {
        if (!agent.agentInfo) continue;

        const uniqueId = `${agent.agentInfo.peerId}-${agent.agentInfo.id}-canvas-${id}`;

        if (!this.canvasPeers.has(uniqueId)) {
          const peer = new RTCPeerConnection({ iceServers: this.config });
          this.canvasPeers.set(uniqueId, peer);
          this.setupPeerListeners(uniqueId);
          this.applyBufferedIceCandidates(uniqueId);

          stream.getTracks().forEach((track) => {
            peer.addTrack(track, stream);
          });

          // Create SDP offer
          const offer = await peer.createOffer();
          await peer.setLocalDescription(offer);

          // Send offer via signaling server
          socket.emit("webrtc_canvas_offer", { offer, id: uniqueId });
        }
      }
    };

    app.nodes.attachNodeCallback((node) => {
      const id = app.nodes.getID(node);
      if (id && hasTag(node, "canvas") && !app.sanitizer.isHidden(id)) {
        app.debug.log(`Creating stream for canvas ${id}`);
        const canvasHandler = new Canvas(
          node as unknown as HTMLCanvasElement,
          id,
          30,
          (stream: MediaStream) => {
            startCanvasStream(stream, id);
          },
          app.debug.error,
        );
        this.canvasMap.set(id, canvasHandler);
        if (this.canvasNodeCheckers.has(id)) {
          clearInterval(this.canvasNodeCheckers.get(id));
        }
        const int = setInterval(() => {
          const isPresent = node.ownerDocument.defaultView && node.isConnected;
          if (!isPresent) {
            this.stopCanvasStream(id);
            clearInterval(int);
          }
        }, 5000);
        this.canvasNodeCheckers.set(id, int);
      }
    });
  }

  private setupPeerListeners(id: string) {
    const peer = this.canvasPeers.get(id);
    if (!peer) return;
    // ICE candidates
    peer.onicecandidate = (event) => {
      if (event.candidate && this.socket) {
        this.socket.emit("webrtc_canvas_ice_candidate", {
          candidate: event.candidate,
          id,
        });
      }
    };
  }

  private playNotificationSound() {
    if ("Audio" in window) {
      new Audio("https://static.openreplay.com/tracker-assist/notification.mp3")
        .play()
        .catch((e) => {
          this.app.debug.warn(e);
        });
    }
  }

  // clear all data
  private clean() {
    if (this.supportConsentRefreshTimer) clearInterval(this.supportConsentRefreshTimer);
    this.supportConsentRefreshTimer = null;
    for (const [tokenId, waiter] of this.supportConsentAckWaiters) {
      clearTimeout(waiter.timer);
      waiter.resolve(false);
      this.supportConsentAckWaiters.delete(tokenId);
    }
    this.closeSessionConfirmWindow();
    // sometimes means new agent connected, so we keep id for control
    this.remoteControl?.releaseControl(false, true);
    if (this.peerReconnectTimeout) {
      clearTimeout(this.peerReconnectTimeout);
      this.peerReconnectTimeout = null;
    }
    if (this.socketReconnectTimeout) {
      clearTimeout(this.socketReconnectTimeout);
      this.socketReconnectTimeout = null;
    }
    this.clearSocketStableReset();
    this.cleanCanvasConnections();
    this.calls.forEach((pc) => pc.close());
    this.calls.clear();
    if (this.socket) {
      this.socket.disconnect();
      this.app.debug.log("Socket disconnected");
    }
    this.canvasMap.clear();
    this.canvasPeers.clear();
    this.canvasNodeCheckers.forEach((int) => clearInterval(int));
    this.canvasNodeCheckers.clear();
    this.iceCandidatesBuffer.clear();
  }

  private cleanCanvasConnections() {
    this.canvasPeers.forEach((pc) => pc.close());
    this.canvasPeers.clear();
    // canvas signalling bypasses emit(); gate it explicitly so nothing is
    // announced to agents before the user approved session viewing
    if (this.sessionApproved) {
      this.socket?.emit("webrtc_canvas_restart");
    }
  }

  private stopCanvasStream(id: number) {
    for (const agent of Object.values(this.agents)) {
      if (!agent.agentInfo) continue;

      const uniqueId = `${agent.agentInfo.peerId}-${agent.agentInfo.id}-canvas-${id}`;
      const peer = this.canvasPeers.get(uniqueId);
      if (peer) {
        this.socket?.emit("webrtc_canvas_stop", { id: uniqueId });
        peer.close();
        this.canvasPeers.delete(uniqueId);
      }
    }
    this.canvasMap.get(id)?.stop();
    this.canvasMap.delete(id);
    const interval = this.canvasNodeCheckers.get(id);
    if (interval) {
      clearInterval(interval);
      this.canvasNodeCheckers.delete(id);
    }
  }

  private applyBufferedIceCandidates(from) {
    const buffer = this.iceCandidatesBuffer.get(from);
    if (buffer) {
      buffer.forEach((candidate) => {
        this.calls.get(from)?.addIceCandidate(new RTCIceCandidate(candidate));
      });
      this.iceCandidatesBuffer.delete(from);
    }
  }

  private publishState = (state: any) => {
    Object.assign(this.tabState, state);
    this.tabBus?.postMessage(state);
  };

  private handleTabStateMessage = (msg: any) => {
    if (!msg) return;

    if (msg.data.type === "assist_state_check") {
      // one message per topic: spreading tabState would carry its own `type`
      // (and a stale `update`) back out and bounce the check between tabs
      if (this.tabState.isCallActive) {
        this.publishState({
          type: "assist_state",
          update: "call",
          isCallActive: true,
          agentIds: this.tabState.agentIds,
        });
      }
      if (this.tabState.rcActive) {
        this.publishState({
          type: "assist_state",
          update: "rc",
          rcActive: this.tabState.rcActive,
        });
      }
    }

    if (msg.data.type === "assist_state") {
      if (msg.data.update === "confirm" && this.options.requestConfirm) {
        // the user answered the session confirm popup in another tab
        if (msg.data.confirmAnswer) {
          if (!this.sessionConfirmed) {
            this.answerSessionConfirm(true, undefined, true);
          }
        } else if (this.sessionConfirmWindow) {
          this.answerSessionConfirm(false, undefined, true);
        }
      }
      // another tab may already be sharing; never mirror a call or remote
      // control into a tab whose user hasn't approved session viewing yet
      if (!this.sessionApproved) {
        Object.assign(this.tabState, msg.data);
        return;
      }
      if (msg.data.update === "call") {
        if (msg.data.isCallActive) {
          if (!this.callUI) {
            this.callUI = new CallWindow(this.app.debug.error, this.options.callUITemplate, this.options.agentShortNames);
          }
          const initiateCallEnd = () => {
            this.emit("call_end");
          }
          this.callUI.showControls(initiateCallEnd);
          if (!this.annot) {
            this.annot = new AnnotationCanvas();
            this.annot.mount();
          }
        } else {
          this.annot?.remove();
          this.annot = null;
          this.callUI?.hideControls();
          this.callUI?.remove();
          this.callUI = null;
        }
      }
      if (msg.data.update === "rc") {
        if (msg.data.rcActive) {
          this.remoteControl?.grantControl(msg.data.rcActive, true);
        } else {
          this.remoteControl?.releaseControl(false, false, true);
        }
      }
      Object.assign(this.tabState, msg.data);
    }
  };
}
