import type {
  AgentResult,
  CapabilityAdvertisement,
  Event,
  InputInjectParams,
  InputRespondParams,
  ListCheckpointsParams,
  ListCheckpointsResult,
  ResourceDownloadParams,
  ResourceDownloadResult,
  ResourceListParams,
  ResourceListResult,
  ResourceReadParams,
  ResourceReadResult,
  ResourceWriteParams,
  RunInputParams,
  RunResult,
  SandboxInputParams,
  SandboxKillParams,
  StateForkParams,
  StateForkResult,
  StateGetParams,
  StateGetResult,
  StorePutParams,
  StoreSearchParams,
  StoreSearchResult,
  SubscribeParams,
  TransportProfile,
  UsageBudgetParams,
} from "@langchain/protocol";

import type { AssembledMessage } from "./messages.js";
import type { TransportAdapter } from "./transport.js";

/**
 * Optional client-level configuration applied to each opened session.
 */
export interface ProtocolClientOptions {
  /**
   * Maximum number of recent events retained for subscription replay.
   */
  eventBufferSize?: number;
  /**
   * Initial command id used when issuing protocol commands.
   */
  startingCommandId?: number;
}

/**
 * Tracks the most recent ordering metadata observed by the client.
 */
export interface SessionOrderingState {
  lastSeenSeq?: number;
  lastAppliedThroughSeq?: number;
  lastEventId?: string;
}

/**
 * Async iterable handle returned for raw protocol event subscriptions.
 */
export interface EventSubscription<TEvent extends Event = Event>
  extends AsyncIterable<TEvent> {
  readonly subscriptionId: string;
  readonly params: SubscribeParams;
  /**
   * Cancels the remote subscription and stops local iteration.
   */
  unsubscribe(): Promise<void>;
}

/**
 * Async iterable handle returned for assembled message subscriptions.
 */
export interface MessageSubscription extends AsyncIterable<AssembledMessage> {
  readonly subscriptionId: string;
  readonly params: SubscribeParams;
  /**
   * Cancels the underlying subscription and stops local iteration.
   */
  unsubscribe(): Promise<void>;
}

/**
 * Capability-gated modules surfaced by a session instance.
 */
export interface SessionModules {
  run: {
    /**
     * Sends input into the active run.
     *
     * @param params - Input payload forwarded to the active run.
     */
    input(params: RunInputParams): Promise<RunResult>;
  };
  agent: {
    /**
     * Retrieves the agent tree for a run.
     *
     * @param params - Optional run selector for the requested tree.
     */
    getTree(params?: { runId?: string }): Promise<AgentResult>;
  };
  resource?: {
    /**
     * Lists available resources.
     *
     * @param params - Resource-list query options.
     */
    list(params: ResourceListParams): Promise<ResourceListResult>;
    /**
     * Reads a resource by identifier.
     *
     * @param params - Resource-read request parameters.
     */
    read(params: ResourceReadParams): Promise<ResourceReadResult>;
    /**
     * Writes content to a resource.
     *
     * @param params - Resource-write payload to persist.
     */
    write(params: ResourceWriteParams): Promise<void>;
    /**
     * Downloads a resource payload.
     *
     * @param params - Resource-download request parameters.
     */
    download(params: ResourceDownloadParams): Promise<ResourceDownloadResult>;
  };
  sandbox?: {
    /**
     * Sends stdin input to a sandbox process.
     *
     * @param params - Sandbox input payload and targeting information.
     */
    input(params: SandboxInputParams): Promise<void>;
    /**
     * Terminates a sandbox process.
     *
     * @param params - Sandbox kill request parameters.
     */
    kill(params: SandboxKillParams): Promise<void>;
  };
  input?: {
    /**
     * Responds to a previously requested input prompt.
     *
     * @param params - Structured input response payload.
     */
    respond(params: InputRespondParams): Promise<void>;
    /**
     * Injects input without waiting for an explicit request.
     *
     * @param params - Structured input injection payload.
     */
    inject(params: InputInjectParams): Promise<void>;
  };
  state?: {
    /**
     * Reads the current session state.
     *
     * @param params - State lookup parameters.
     */
    get(params: StateGetParams): Promise<StateGetResult>;
    /**
     * Searches the backing state store.
     *
     * @param params - State-store search parameters.
     */
    storeSearch(params: StoreSearchParams): Promise<StoreSearchResult>;
    /**
     * Writes a record into the backing state store.
     *
     * @param params - State-store write payload.
     */
    storePut(params: StorePutParams): Promise<void>;
    /**
     * Lists checkpoints for the session state.
     *
     * @param params - Checkpoint list query parameters.
     */
    listCheckpoints(params: ListCheckpointsParams): Promise<ListCheckpointsResult>;
    /**
     * Forks session state into a new branch.
     *
     * @param params - Fork request parameters describing the source state.
     */
    fork(params: StateForkParams): Promise<StateForkResult>;
  };
  usage?: {
    /**
     * Applies usage budget limits to the session.
     *
     * @param params - Budget configuration to apply.
     */
    setBudget(params: UsageBudgetParams): Promise<void>;
  };
}

/**
 * Low-level result of opening a session when both transport and metadata are
 * needed by the caller.
 */
export interface ClientOpenResult {
  sessionId: string;
  capabilities: CapabilityAdvertisement;
  transport: TransportProfile;
  adapter: TransportAdapter;
}

