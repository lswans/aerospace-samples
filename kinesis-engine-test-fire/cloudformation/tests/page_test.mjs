// Page test against tests/mock_api.py. Fails (exit 1) unless records = 20,000,
// peak = 2,000 rec/s, the FLOW HIGH alarm shows a peak above 1000 L/min, the flow readout
// is in L/min, the alarm clears on the next burn, reduced motion stops the tube animation,
// and there are zero console errors.
//   node tests/page_test.mjs http://127.0.0.1:8721/ evidence
import { chromium } from "playwright";
const [url, dir = "evidence"] = process.argv.slice(2);
const b = await chromium.launch();
const p = await b.newPage({ viewport: { width: 1440, height: 1000 }, deviceScaleFactor: 2 });
const errors = [];
p.on("console", (m) => m.type() === "error" && errors.push(m.text()));
p.on("pageerror", (e) => errors.push(String(e)));
await p.goto(url, { waitUntil: "networkidle" });
const ids = ["status", "rRecords", "peakRate", "rThrust", "rPred", "rTemp", "rBurn", "rPress", "rFlow", "rImpulse", "rTime", "latency", "rowcount"];
const st = async (tag) => {
  const o = {};
  for (const id of ids) o[id] = await p.textContent("#" + id);
  o.dropdowns = await p.locator("select").count();
  o.alarmVisible = await p.isVisible("#flowAlarm");
  console.log(tag, JSON.stringify(o));
  return o;
};
const checks = [];
const check = (name, ok, detail = "") => { checks.push(ok); console.log(`${ok ? "ok  " : "FAIL"} ${name}${detail ? ": " + detail : ""}`); };

const before = await st("before");
check("no alarm before burn", !before.alarmVisible);
await p.click("#burn");
await p.waitForTimeout(5000);
await st("during");
await p.screenshot({ path: `${dir}/kinesis-pipe-during.png` });

// Flow surge is at t = 4.6-5.4 s of burn data; with ~2-4 s pipeline latency it lands ~8 s in.
await p.waitForSelector("#flowAlarm:not([hidden])", { timeout: 30000 });
// Screenshot while the newest frame is over the limit, so the tubes are red in the evidence.
const tubesRed = await p.waitForFunction(() => document.querySelector("#tubes").classList.contains("over"),
  null, { timeout: 5000, polling: 50 }).then(() => true, () => false);
check("tubes turn red over the limit", tubesRed);
await p.screenshot({ path: `${dir}/flow-alarm.png`, fullPage: true });
await p.waitForTimeout(1500);   // let the rest of the surge frames arrive so the peak settles
const alarmText = (await p.textContent("#alarmText")).trim();
const alarmMeta = (await p.textContent("#alarmMeta")).trim();
const alarm = {
  text: alarmText, meta: alarmMeta, role: await p.getAttribute("#flowAlarm", "role"),
  statusColor: await p.$eval("#status", (e) => getComputedStyle(e).color),
  flowChart: await p.isVisible("#cFlow"),
};
console.log("alarm", JSON.stringify(alarm));
const m = alarmText.match(/^FLOW HIGH: ([\d,]+) L\/min at t=(\d+\.\d+) s$/);
const peakLpm = m ? Number(m[1].replace(/,/g, "")) : NaN;
check("banner text format", !!m, alarmText);
check("banner peak > 1000 L/min", peakLpm > 1000, String(peakLpm));
check("banner t in surge window", m && Number(m[2]) > 4.5 && Number(m[2]) < 5.5, m && m[2]);
check("banner role=alert", alarm.role === "alert");
check("status turns red", alarm.statusColor === "rgb(255, 77, 77)", alarm.statusColor);
check("alarm count + first crossed shown", /\d+ alarm frames? · first crossed t=\d+\.\d+ s/.test(alarmMeta), alarmMeta);
check("flow chart present", alarm.flowChart);

await p.waitForFunction(() => !document.querySelector("#burn").disabled, null, { timeout: 90000 });
const after = await st("after");
await p.screenshot({ path: `${dir}/kinesis-pipe-after.png` });
check("records 20,000", after.rRecords === "20,000", after.rRecords);
check("peak 2,000 rec/s", after.peakRate === "2,000 rec/s", after.peakRate);
check("flow readout in L/min", /^[\d,]+ L\/min$/.test(after.rFlow), after.rFlow);
check("alarm still shown after burn", after.alarmVisible);
check("no dropdowns", after.dropdowns === 0);

// Next burn resets the page and clears the banner.
await p.click("#burn");
await p.waitForFunction(() => document.querySelector("#status").textContent !== "Burn complete", null, { timeout: 5000 });
check("banner clears on next burn", !(await p.isVisible("#flowAlarm")));
check("status red cleared", !(await p.$eval("#status", (e) => e.classList.contains("alarm-on"))));

// Reduced motion: tube stripes are solid and do not move.
const rm = await b.newPage({ reducedMotion: "reduce" });
rm.on("pageerror", (e) => errors.push(String(e)));
await rm.goto(url, { waitUntil: "networkidle" });
const dash = await rm.$eval("#tubes .flow", (e) => getComputedStyle(e).strokeDasharray);
const off1 = await rm.$eval("#tubes .flow", (e) => e.style.strokeDashoffset);
await rm.waitForTimeout(500);
const off2 = await rm.$eval("#tubes .flow", (e) => e.style.strokeDashoffset);
check("reduced motion: no dashes, no animation", dash === "none" && off1 === off2 && off1 === "", `${dash} '${off1}' '${off2}'`);

console.log("errors:", JSON.stringify(errors));
check("0 console errors", errors.length === 0);
await b.close();
const ok = checks.every(Boolean);
console.log(ok ? "PAGE TEST PASS" : "PAGE TEST FAIL");
process.exit(ok ? 0 : 1);
