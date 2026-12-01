"""Write the seeded SYNTHETIC telemetry for one full 2000 Hz test burn.

The data is made up by the formulas below. It is not from any real engine or test.
10 s x 2000 Hz = 20,000 rows (8 s burn + 2 s cooldown). Fixed RNG seed, so every replayed
burn sends the exact same rows and the counts can be checked.

    python3 tools/make_seed.py                 # writes src/burn/seed/burn-2000hz.json.gz
    python3 tools/make_seed.py /tmp/seed.gz    # writes somewhere else (to compare)
"""
import gzip, json, math, os, random, sys

HZ, BURN_TIME, COOLDOWN, SEED = 2000, 8.0, 2.0, 20261126
ISP, G0 = 220.0, 9.80665
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src", "burn", "seed",
                   "burn-2000hz.json.gz")


def sample(t, rnd):
    level = max(0.0, min(t / 0.4, (BURN_TIME - t) / 0.6, 1.0))
    thrust = 1800 * level * (1 + 0.03 * math.sin(t * 40)) + rnd.gauss(0, 15)
    burn_rate = max(0.0, 0.83 * level + rnd.gauss(0, 0.01))
    temp = 25 + 2900 * (1 - math.exp(-t / 1.2)) * (0.4 + 0.6 * level) + rnd.gauss(0, 8)
    pressure = max(0.0, 35 * level + rnd.gauss(0, 0.3))
    # Synthetic propellant flow in L/min with a surge centred on t = 5 s that crosses the
    # 1000 L/min alarm limit. A demo signal only: it is NOT derived from burn_rate.
    surge = 260 * math.exp(-((t - 5.0) / 0.35) ** 2)
    flow = max(0.0, level * 900 * (1 + 0.02 * math.sin(t * 25)) + rnd.gauss(0, 8) + level * surge)
    return {"t": round(t, 4), "thrust_n": round(max(thrust, 0), 1),
            "predicted_thrust_n": round(burn_rate * ISP * G0, 1), "burn_rate_kg_s": round(burn_rate, 4),
            "chamber_temp_c": round(temp, 1), "chamber_pressure_bar": round(pressure, 2),
            "flow_rate_lpm": round(flow, 1)}


def build():
    rnd = random.Random(SEED)
    n = int((BURN_TIME + COOLDOWN) * HZ)
    return {"hz": HZ, "duration_s": BURN_TIME + COOLDOWN, "rows": [sample(i / HZ, rnd) for i in range(n)]}


if __name__ == "__main__":
    OUT = sys.argv[1] if len(sys.argv) > 1 else OUT
    data = build()
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with gzip.open(OUT, "wt") as f:
        json.dump(data, f, separators=(",", ":"))
    print(f"{len(data['rows'])} rows at {data['hz']} Hz -> {os.path.normpath(OUT)} ({os.path.getsize(OUT)} bytes)")
