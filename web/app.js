// ChronoGraph time-travel UI — vanilla JS, no build step.
//
// Architecture:
//   /timeline   → sets scrubber min/max + tick markers
//   /graph?ts=  → re-renders Cytoscape on scrubber input
//   /entities/{id}/context?ts=  → side panel on node click
//
// Everything is keyed off the current scrubber timestamp; "Now" sends no ts.

const cyEl = document.getElementById("cy");
const scrubber = document.getElementById("scrubber");
const tsLabel = document.getElementById("ts-label");
const liveBtn = document.getElementById("btn-live");
const playBtn = document.getElementById("btn-play");
const panel = document.getElementById("panel");
const panelClose = document.getElementById("panel-close");
const statNodes = document.getElementById("stat-nodes");
const statEvents = document.getElementById("stat-events");
const statIncidents = document.getElementById("stat-incidents");

cytoscape.use(cytoscapeDagre);

const cy = cytoscape({
  container: cyEl,
  layout: { name: "dagre", rankDir: "TB", spacingFactor: 1.3 },
  style: [
    // Card pattern: dark uniform body, colored border carries the status.
    // Reads like a Linear/Datadog dashboard chip instead of a Lego brick.
    {
      selector: "node",
      style: {
        label: "data(label)",
        color: "#e6edf3",
        "font-size": "12px",
        "font-weight": 500,
        "text-valign": "center",
        "text-halign": "center",
        "text-wrap": "wrap",
        "text-max-width": "110px",
        "background-color": "#1c2230",
        "background-opacity": 1,
        "border-width": 2,
        "border-color": "#2a3140",
        width: 130,
        height: 70,
        shape: "round-rectangle",
        padding: "6px",
      },
    },
    {
      selector: 'node[status = "healthy"]',
      style: { "border-color": "#2ea043", "border-width": 2 },
    },
    {
      selector: 'node[status = "degraded"]',
      style: { "border-color": "#bb8009", "border-width": 3 },
    },
    {
      selector: 'node[status = "critical"]',
      style: { "border-color": "#da3633", "border-width": 4, color: "#ffd0cf" },
    },
    {
      selector: 'node[status = "firing"]',
      style: { "border-color": "#a371f7", "border-width": 3 },
    },
    {
      selector: 'node[status = "resolved"]',
      style: { "border-color": "#388bfd", "border-width": 2 },
    },
    {
      selector: 'node[status = "unknown"]',
      style: { "border-color": "#484f58", "border-width": 2 },
    },
    // Incidents: diamond shape to read as a different kind of entity. Open
    // incidents glow red; resolved fall back to a calmer slate.
    {
      selector: 'node[type = "incident"]',
      style: {
        shape: "diamond",
        "border-color": "#484f58",
        "border-width": 2,
        width: 110,
        height: 110,
      },
    },
    {
      selector: 'node[type = "incident"][status = "open"]',
      style: { "border-color": "#da3633", "border-width": 4, color: "#ffd0cf" },
    },
    {
      selector: "edge",
      style: {
        width: 1.5,
        "line-color": "#3a4255",
        "target-arrow-color": "#3a4255",
        "target-arrow-shape": "triangle",
        "curve-style": "bezier",
        label: "data(label)",
        "font-size": "10px",
        color: "#8b949e",
        "text-rotation": "autorotate",
        "text-background-color": "#0e1116",
        "text-background-opacity": 1,
        "text-background-padding": "2px",
      },
    },
    {
      selector: 'edge[rel = "depends_on"]',
      style: { "line-color": "#58a6ff", "target-arrow-color": "#58a6ff" },
    },
    {
      selector: 'edge[rel = "triggers"]',
      style: { "line-color": "#d29922", "target-arrow-color": "#d29922", "line-style": "dashed" },
    },
    {
      selector: 'edge[rel = "monitors"]',
      style: { "line-color": "#bf3989", "target-arrow-color": "#bf3989" },
    },
  ],
});

let timeline = null;
let currentTs = null; // null means "now"
let currentNodeId = null;

// ---- API helpers ----

async function fetchJSON(path) {
  const r = await fetch(path);
  if (!r.ok) throw new Error(`${path} → ${r.status}`);
  return r.json();
}

function tsParam() {
  return currentTs ? `?ts=${encodeURIComponent(currentTs)}` : "";
}

// ---- Scrubber wiring ----

async function loadTimeline() {
  timeline = await fetchJSON("/timeline");
  if (!timeline.count) {
    tsLabel.textContent = "(no events)";
    scrubber.disabled = true;
    return;
  }
  scrubber.min = 0;
  scrubber.max = timeline.count - 1;
  scrubber.value = timeline.count - 1;
  updateTsLabel("now (live)");
}

function tsForScrubber(i) {
  if (!timeline) return null;
  const m = timeline.markers[i];
  return m ? m.ts : null;
}

function updateTsLabel(text) {
  tsLabel.textContent = text;
}

scrubber.addEventListener("input", () => {
  const i = parseInt(scrubber.value, 10);
  const ts = tsForScrubber(i);
  currentTs = ts;
  const m = timeline.markers[i];
  updateTsLabel(`${ts} · ${m.event_type} → ${m.entity_id}`);
  refreshGraph();
  if (currentNodeId) refreshPanel(currentNodeId);
});

liveBtn.addEventListener("click", () => {
  stopPlayback();
  currentTs = null;
  if (timeline && timeline.count) {
    scrubber.value = timeline.count - 1;
  }
  updateTsLabel("now (live)");
  refreshGraph();
  if (currentNodeId) refreshPanel(currentNodeId);
});

// --- Auto-advance playback (for screencasts) ---

let playTimer = null;
function startPlayback() {
  if (playTimer) return;
  playBtn.textContent = "❚❚";
  playBtn.title = "Pause";
  // Advance one tick every 800ms. If user is at the end, restart from beginning.
  playTimer = setInterval(() => {
    if (!timeline || !timeline.count) return;
    let i = parseInt(scrubber.value, 10);
    if (i >= timeline.count - 1) {
      i = 0;
    } else {
      i += 1;
    }
    scrubber.value = i;
    scrubber.dispatchEvent(new Event("input"));
  }, 800);
}
function stopPlayback() {
  if (!playTimer) return;
  clearInterval(playTimer);
  playTimer = null;
  playBtn.textContent = "▶";
  playBtn.title = "Auto-advance scrubber";
}
playBtn.addEventListener("click", () => {
  if (playTimer) stopPlayback();
  else startPlayback();
});
scrubber.addEventListener("mousedown", stopPlayback);

// ---- Graph rendering ----

function nodeStatus(state) {
  if (!state) return "unknown";
  const s = state.status;
  if (typeof s === "string") return s.toLowerCase();
  return "unknown";
}

async function refreshGraph() {
  const data = await fetchJSON(`/graph${tsParam()}`);
  const elements = [];
  for (const n of data.nodes || []) {
    // Friendlier label: trim long UUIDs from incident entity IDs so the chip
    // reads "incident #019e50fa" instead of clipping mid-UUID.
    const shortId = n.entity_id.startsWith("incident-")
      ? "incident\n#" + n.entity_id.slice("incident-".length)
      : n.entity_id;
    elements.push({
      data: {
        id: n.entity_id,
        label: `${shortId}\nv${n.version}`,
        status: nodeStatus(n.state),
        type: n.entity_type,
      },
    });
  }
  for (const e of data.edges || []) {
    elements.push({
      data: {
        id: `${e.from}|${e.relationship}|${e.to}`,
        source: e.from,
        target: e.to,
        rel: e.relationship,
        label: e.relationship,
      },
    });
  }
  cy.elements().remove();
  cy.add(elements);
  cy.layout({ name: "dagre", rankDir: "TB", spacingFactor: 1.3 }).run();

  // Stats: count nodes + open incidents at this timestamp; events count comes
  // from the unchanging timeline payload.
  if (statNodes) statNodes.textContent = (data.nodes || []).length;
  if (statEvents && timeline) statEvents.textContent = timeline.count;
  if (statIncidents) {
    const open = (data.nodes || []).filter(
      (n) => n.entity_type === "incident" && (n.state || {}).status === "open",
    ).length;
    statIncidents.textContent = open;
  }
}

cy.on("tap", "node", (evt) => {
  currentNodeId = evt.target.id();
  panel.classList.remove("hidden");
  refreshPanel(currentNodeId);
});

panelClose.addEventListener("click", () => {
  panel.classList.add("hidden");
  currentNodeId = null;
});

// ---- Side panel ----

async function refreshPanel(entityId) {
  let ctx;
  try {
    ctx = await fetchJSON(`/entities/${encodeURIComponent(entityId)}/context${tsParam()}`);
  } catch (e) {
    document.getElementById("panel-title").textContent = entityId;
    document.getElementById("panel-meta").textContent = "(no data at this timestamp)";
    document.getElementById("panel-state").textContent = "";
    document.getElementById("panel-rules").innerHTML = '<li class="muted">none</li>';
    document.getElementById("panel-events").innerHTML = "";
    return;
  }
  document.getElementById("panel-title").textContent = ctx.entity_id;
  document.getElementById("panel-meta").textContent =
    `${ctx.entity_type} · v${ctx.version} · as_of ${ctx.as_of}`;
  document.getElementById("panel-state").textContent = JSON.stringify(ctx.live_state, null, 2);

  const rulesUl = document.getElementById("panel-rules");
  rulesUl.innerHTML = "";
  if (!ctx.rules_fired || !ctx.rules_fired.length) {
    rulesUl.innerHTML = '<li class="muted">none</li>';
  } else {
    for (const r of ctx.rules_fired) {
      const li = document.createElement("li");
      li.textContent = r;
      rulesUl.appendChild(li);
    }
  }

  const eventsOl = document.getElementById("panel-events");
  eventsOl.innerHTML = "";
  for (const ev of (ctx.recent_events || []).slice(0, 15)) {
    const li = document.createElement("li");
    const tsShort = ev.occurred_at.replace("T", " ").replace("Z", "").slice(0, 19);
    li.innerHTML =
      `<span class="ev-type">${ev.event_type} v${ev.version}</span>` +
      `<span class="ev-ts">${tsShort}</span>`;
    eventsOl.appendChild(li);
  }
}

// ---- Init ----

(async () => {
  try {
    await loadTimeline();
    await refreshGraph();
  } catch (e) {
    document.body.insertAdjacentHTML(
      "afterbegin",
      `<div style="background:#5a1d1d;padding:12px 16px;color:#fff;">
         Failed to load ChronoGraph data: ${e.message}.
         Is the API running on this host?
       </div>`,
    );
  }
})();
