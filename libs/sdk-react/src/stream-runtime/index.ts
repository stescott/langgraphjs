import type { Client, StreamProtocol } from "@langchain/langgraph-sdk";
import type { StreamRuntime } from "./types.js";
import { LegacyStreamRuntime } from "./legacy.js";
import { ProtocolStreamRuntime } from "./protocol/runtime.js";

export function createStreamRuntime<
  StateType extends Record<string, unknown>,
  UpdateType,
  ConfigurableType extends Record<string, unknown>,
  CustomType,
>(
  client: Client<StateType, UpdateType, CustomType>,
  streamProtocol?: StreamProtocol,
  protocolFetch?: typeof fetch,
  protocolWebSocketFactory?: (url: string) => WebSocket,
): StreamRuntime<StateType, UpdateType, ConfigurableType, CustomType> {

  if (streamProtocol === "v2-sse" || streamProtocol === "v2-websocket") {
    const protocolRuntime = new ProtocolStreamRuntime<
      StateType,
      UpdateType,
      ConfigurableType,
      CustomType
    >(client, streamProtocol, {
      protocolFetch,
      protocolWebSocket: protocolWebSocketFactory,
    });
    return {
      submit: async (args) => protocolRuntime.submit(args),
      join: async (args) => protocolRuntime.join(args),
    };
  }

  return new LegacyStreamRuntime<
    StateType,
    UpdateType,
    ConfigurableType,
    CustomType
  >(client);
}

export type { StreamRuntime } from "./types.js";
