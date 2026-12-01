// One data path: Burn Lambda -> Kinesis raw -> EventBridge Pipe (50 ms frames) -> Kinesis frames
// -> Poll Lambda -> this page. config.js is written at deploy time by the stack.
const CFG = window.ROCKET_CONFIG || {};
const API = (CFG.apiUrl || "").replace(/\/$/, "");
const DURATION = 10, POLL_MS = 400;
const $ = (id) => document.getElementById(id);
// Flow alarm limit in L/min. config.js may set flowLimitLpm; anything not a positive number -> 1000.
const FLOW_LIMIT_LPM = Number(CFG.flowLimitLpm) > 0 && Number.isFinite(Number(CFG.flowLimitLpm)) ? Number(CFG.flowLimitLpm) : 1000;
const REDUCED_MOTION = window.matchMedia && matchMedia("(prefers-reduced-motion: reduce)").matches;

let rows = [], iterators = null, burning = false, impulse = 0, lastT = 0, pollTimer = null, quietPolls = 0;
let recordsTotal = 0, sumN = 0, peak = 0, burnId = null;
let flowNow = 0, alarm = null;   // alarm: {count, firstT, peak, peakT} once a frame exceeds the limit

// ---------- charts ----------
const charts = {
  thrust: { el: $("cThrust"), max: 2200, series: [["thrust_n", "#ffb347"], ["predicted_thrust_n", "#5aa0ff"]] },
  temp:   { el: $("cTemp"),   max: 3200, series: [["chamber_temp_c", "#ff5a36"]] },
  burn:   { el: $("cBurn"),   max: 1.0,  series: [["burn_rate_kg_s", "#7ee787"]] },
  press:  { el: $("cPress"),  max: 40,   series: [["chamber_pressure_bar", "#d2a8ff"]] },
  flow:   { el: $("cFlow"),   max: Math.max(1400, FLOW_LIMIT_LPM * 1.4), limit: FLOW_LIMIT_LPM,
            series: [["flow_rate_max_lpm", "rgba(57,208,216,.4)"], ["flow_rate_lpm", "#39d0d8"]] },
};
const fmt = (v) => v >= 100 ? Math.round(v) : v >= 10 ? v.toFixed(1) : v.toFixed(2);

function drawChart(c) {
  const cv = c.el, dpr = devicePixelRatio || 1;
  const w = cv.clientWidth, h = cv.clientHeight;
  if (cv.width !== w * dpr) { cv.width = w * dpr; cv.height = h * dpr; }
  const g = cv.getContext("2d"); g.setTransform(dpr, 0, 0, dpr, 0, 0);
  g.clearRect(0, 0, w, h);
  const L = 44, B = 18, pw = w - L - 8, ph = h - B - 8;
  g.strokeStyle = "#232a37"; g.fillStyle = "#8a94a6"; g.font = "11px system-ui"; g.lineWidth = 1;
  for (let i = 0; i <= 4; i++) {
    const y = 8 + ph - (ph * i) / 4;
    g.beginPath(); g.moveTo(L, y); g.lineTo(L + pw, y); g.stroke();
    g.fillText(fmt(c.max * i / 4), 4, y + 4);
  }
  for (let s = 0; s <= DURATION; s += 2) g.fillText(s + "s", L + (pw * s) / DURATION - 6, h - 4);
  for (const [key, color] of c.series) {
    g.strokeStyle = color; g.lineWidth = 2; g.beginPath();
    rows.forEach((r, i) => {
      const x = L + (pw * Math.min(r.t, DURATION)) / DURATION;
      const y = 8 + ph - (ph * Math.min(r[key], c.max)) / c.max;
      i ? g.lineTo(x, y) : g.moveTo(x, y);
    });
    g.stroke();
  }
  if (c.limit) {
    const y = 8 + ph - (ph * c.limit) / c.max;
    g.save(); g.strokeStyle = "#ff4d4d"; g.lineWidth = 1.5; g.setLineDash([6, 4]);
    g.beginPath(); g.moveTo(L, y); g.lineTo(L + pw, y); g.stroke(); g.restore();
    g.fillStyle = "#ff4d4d"; g.fillText(`limit ${c.limit} L/min`, L + pw - 110, y - 4);
  }
}
function drawAll() { Object.values(charts).forEach(drawChart); }

// ---------- engine animation ----------
function setFlame(thrust) {
  const k = Math.max(0, Math.min(thrust / 1800, 1.1));
  const plume = $("plume"), flick = 1 + (Math.random() - 0.5) * 0.12;
  plume.setAttribute("opacity", k > 0.02 ? Math.min(1, k * 1.2) : 0);
  plume.setAttribute("transform", `translate(200 480) scale(${(0.6 + 0.5 * k) * flick} ${(0.3 + 0.9 * k) * flick}) translate(-200 -480)`);
  $("engine").classList.toggle("burning", k > 0.1);
}

// ---------- propellant flow in the tubes ----------
// The dash pattern moves along the tube at a speed proportional to flow (120 px/s at 1000 L/min).
// With prefers-reduced-motion the stripe is a solid, static fill whose opacity shows flow.
const flowPaths = document.querySelectorAll("#tubes .flow");
let dashOffset = 0, lastFrameMs = null;
// over: true when any frame in the newest batch peaked above the limit. A poll can carry ~1 s of
// frames, so the newest frame alone would hide a short surge in the middle of the batch.
function setFlow(lpm, over = false) {
  flowNow = Math.max(0, lpm || 0);
  $("tubes").classList.toggle("over", over || flowNow > FLOW_LIMIT_LPM);
  const op = flowNow > 1 ? Math.min(1, 0.45 + 0.55 * flowNow / FLOW_LIMIT_LPM) : 0.35;
  flowPaths.forEach((p) => p.style.opacity = op);
}
function animateFlow(ms) {
  if (lastFrameMs != null) dashOffset -= (flowNow / 1000) * 120 * (ms - lastFrameMs) / 1000;
  lastFrameMs = ms;
  flowPaths.forEach((p) => p.style.strokeDashoffset = dashOffset.toFixed(1));
  requestAnimationFrame(animateFlow);
}
if (!REDUCED_MOTION) requestAnimationFrame(animateFlow);

// ---------- flow alarm ----------
function checkAlarm(frames) {   // returns true if any of these frames is over the limit
  let changed = false;
  for (const r of frames) {
    const fmax = r.flow_rate_max_lpm ?? r.flow_rate_lpm;
    if (!(fmax > FLOW_LIMIT_LPM)) continue;
    if (!alarm) alarm = { count: 0, firstT: r.t, peak: 0, peakT: r.t };
    alarm.count += 1; changed = true;
    if (fmax > alarm.peak) { alarm.peak = fmax; alarm.peakT = r.t; }
  }
  if (!changed) return false;
  $("alarmText").textContent = `FLOW HIGH: ${Math.round(alarm.peak).toLocaleString("en-US")} L/min at t=${alarm.peakT.toFixed(2)} s`;
  $("alarmMeta").textContent = `limit ${FLOW_LIMIT_LPM} L/min · ${alarm.count} alarm frame${alarm.count === 1 ? "" : "s"} · first crossed t=${alarm.firstT.toFixed(2)} s`;
  $("flowAlarm").hidden = false;
  $("status").classList.add("alarm-on");
  return true;
}
function clearAlarm() {
  alarm = null;
  $("flowAlarm").hidden = true;
  $("alarmText").textContent = ""; $("alarmMeta").textContent = "";
  $("status").classList.remove("alarm-on");
}

// ---------- state ----------
function appendStreamRows(newRows) {
  const body = $("streamRows"), fragment = document.createDocumentFragment();
  for (const r of newRows) {
    const tr = document.createElement("tr");
    for (const value of [
      `${r.t.toFixed(2)} s`, `${Math.round(r.thrust_n)} N`, `${Math.round(r.predicted_thrust_n)} N`,
      `${Math.round(r.chamber_temp_c)} °C`, `${r.burn_rate_kg_s.toFixed(3)} kg/s`,
      `${r.chamber_pressure_bar.toFixed(1)} bar`, `${Math.round(r.flow_rate_lpm || 0)} L/min`, `${r.n}`
    ]) {
      const td = document.createElement("td"); td.textContent = value; tr.appendChild(td);
    }
    fragment.prepend(tr);
  }
  body.prepend(fragment);
  $("streamCount").textContent = body.rows.length;
}

function ingest(newRows, latency) {
  // Only frames from the burn this page started, in time order.
  const mine = newRows.filter((r) => r.burn_id === burnId && (!rows.length || r.t > rows[rows.length - 1].t));
  if (latency != null && mine.length) $("latency").textContent = `${latency} ms`;
  if (!mine.length) return;
  appendStreamRows(mine);
  const batchOver = checkAlarm(mine);
  for (const r of mine) {
    impulse += r.thrust_n * Math.max(0, r.t - lastT); lastT = r.t;
    rows.push(r);
    sumN += r.n || 0;
    recordsTotal = Math.max(recordsTotal, r.records_total || 0, sumN);
    if (r.n && r.bucket_ms) peak = Math.max(peak, Math.round(r.n * 1000 / r.bucket_ms));
  }
  const r = rows[rows.length - 1];
  $("rThrust").textContent = `${Math.round(r.thrust_n)} N`;
  $("rPred").textContent = `${Math.round(r.predicted_thrust_n)} N`;
  $("rTemp").textContent = `${Math.round(r.chamber_temp_c)} °C`;
  $("rBurn").textContent = `${r.burn_rate_kg_s.toFixed(3)} kg/s`;
  $("rPress").textContent = `${r.chamber_pressure_bar.toFixed(1)} bar`;
  $("rFlow").textContent = `${Math.round(r.flow_rate_lpm || 0).toLocaleString("en-US")} L/min`;
  $("rImpulse").textContent = `${Math.round(impulse)} N·s`;
  $("rTime").textContent = `${r.t.toFixed(1)} s`;
  $("rRecords").textContent = recordsTotal.toLocaleString("en-US");
  $("rowcount").textContent = `${recordsTotal.toLocaleString("en-US")} records (${rows.length} frames)`;
  $("peakRate").textContent = `${peak.toLocaleString("en-US")} rec/s`;
  setFlame(r.thrust_n);
  setFlow(r.flow_rate_lpm, batchOver);
  drawAll();
}

function reset() {
  rows = []; impulse = 0; lastT = 0; quietPolls = 0; recordsTotal = 0; sumN = 0; peak = 0;
  $("peakRate").textContent = "--"; $("latency").textContent = "--";
  $("streamRows").replaceChildren(); $("streamCount").textContent = "0";
  $("rowcount").textContent = "0 records"; $("rRecords").textContent = "0";
  $("rFlow").textContent = "0 L/min";
  clearAlarm(); setFlame(0); setFlow(0); drawAll();
}

function finish(msg) {
  burning = false; clearInterval(pollTimer);
  document.querySelector(".path").classList.remove("live");
  $("status").textContent = msg || "Burn complete"; $("burn").disabled = false; $("burn").classList.add("armed");
  setFlame(0); setFlow(0);
}

// ---------- API ----------
async function post(path, body) {
  const res = await fetch(API + path, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body || {}) });
  if (!res.ok) throw new Error(`${path} ${res.status}`);
  return res.json();
}

async function pollOnce() {
  const data = await post("/poll", { iterators });
  iterators = data.iterators;
  ingest(data.rows, data.latency_ms);
  quietPolls = data.rows.length ? 0 : quietPolls + 1;
  if (rows.length && lastT >= DURATION - 0.1 && quietPolls >= 5) finish();
  if (quietPolls > 75) finish(rows.length ? "Burn complete" : "No data (see troubleshooting)");
}

async function initiateBurn() {
  if (!API) { $("status").textContent = "No API configured"; return; }
  $("burn").disabled = true; $("burn").classList.remove("armed");
  $("status").textContent = "Igniting"; reset(); burning = true;
  document.querySelector(".path").classList.add("live");
  try {
    if (!iterators) await pollOnce();
    const b = await post("/burn", {});
    burnId = b.burn_id;
    $("status").textContent = "Burning";
    let inFlight = false;
    pollTimer = setInterval(() => {
      if (inFlight || !burning) return;
      inFlight = true;
      pollOnce().catch((e) => { console.warn(e); $("status").textContent = "Poll retrying"; })
        .finally(() => { inFlight = false; });
    }, POLL_MS);
  } catch (e) {
    console.error(e); finish("API error");
  }
}

$("burn").addEventListener("click", initiateBurn);
$("burn").classList.add("armed");
$("status").textContent = API ? "Idle" : "No API configured";
$("flowLimitLabel").textContent = FLOW_LIMIT_LPM;
window.addEventListener("resize", drawAll);
setFlow(0);
drawAll();
