import { invoke } from "./api.js";
import { state, NOTES_PEER } from "./state.js";

let revision = 0;

export function refreshLanDiscovery() {
  const sessionId = state.sessionId;
  if (sessionId === null) return;
  const peer = state.currentPeer;
  const eligible = peer !== null && peer !== NOTES_PEER && !state.blocked.has(peer);
  void invoke("set_auto_lan_peer", {
    sessionId,
    revision: ++revision,
    peer: eligible ? peer : null,
  }).catch((error) => {
    if (state.developmentBuild) console.error("Could not update LAN discovery", error);
  });
}
