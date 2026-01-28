require("dotenv").config();
const express = require("express");
const axios = require("axios");
const csv = require("csv-parser");
const cron = require("node-cron");
const { InfluxDB, Point } = require("@influxdata/influxdb-client");

const app = express();
const PORT = process.env.PORT || 3000;

// --- CONFIG CHECK ---
if (!process.env.INFLUX_TOKEN) {
  console.error("Error: INFLUX_TOKEN is missing in .env file.");
  process.exit(1);
}

// --- INFLUXDB SETUP ---
const influxDB = new InfluxDB({
  url: process.env.INFLUX_URL,
  token: process.env.INFLUX_TOKEN,
});
// Write Options: Batching for performance (Safe for low RAM)
const writeApi = influxDB.getWriteApi(
  process.env.INFLUX_ORG,
  process.env.INFLUX_BUCKET,
  "ns",
  {
    batchSize: 1000,
    flushInterval: 60000,
  },
);

const CSV_URL = `https://docs.google.com/spreadsheets/d/${process.env.GOOGLE_SHEET_ID}/export?format=csv`;

// --- HELPER: SCORING & NORMALIZATION ---
function calculateScores(value) {
  if (!value) return { valid: 0 }; // Ignore empty

  // Normalize: Lowercase, remove symbols, trim
  let valStr = String(value)
    .toLowerCase()
    .replace(/[()\[\]↑â†‘]/g, "")
    .trim();

  // 1. CANCELED (Valid=1 so it shows in Dashboard)
  if (valStr.includes("canceled") || valStr.includes("n/a")) {
    return { prep: 0, integ: 0, valid: 1, label: "Canceled" };
  }

  // 2. WAIT DATA (Fixes 'wait daat' typo)
  if (valStr.includes("wait")) {
    return { prep: 0, integ: 0, valid: 1, label: "Wait Data" };
  }

  // 3. DONE
  if (valStr.includes("done")) {
    return { prep: 1, integ: 1, valid: 1, label: "Done" };
  }

  // 4. IN PROGRESS
  if (valStr.includes("in progress")) {
    return { prep: 1, integ: 0, valid: 1, label: "In Progress" };
  }

  // Default: Ignore unknown text
  return { valid: 0 };
}

// --- CORE FUNCTION: SYNC DATA ---
async function syncData(source = "Manual") {
  console.log(`[${new Date().toISOString()}] 🔄 Sync Started via ${source}...`);
  let processedRows = 0;
  const timestamp = new Date(); // Same timestamp for the whole batch
  try {
    const response = await axios.get(CSV_URL, { responseType: "stream" });
    const stream = response.data.pipe(csv({ skipLines: 4 })); // Skip header rows

    stream.on("data", (row) => {
      // 1. Get System Name
      const systemKey = Object.keys(row).find(
        (k) => k && k.toLowerCase().includes("system"),
      );
      const systemName = row[systemKey];
      if (!systemName) return;

      // 2. Get Protocol (New Feature!)
      const protocolKey = Object.keys(row).find(
        (k) => k && k.toLowerCase().includes("protocol"),
      );
      const protocolName =
        protocolKey && row[protocolKey] ? row[protocolKey] : "-";

      // 3. Loop through Buildings (Components)
      Object.keys(row).forEach((key) => {
        // Filter out non-building columns
        if (
          key.toLowerCase().includes("system") ||
          key.toLowerCase().includes("protocol") ||
          key.toLowerCase().includes("data point") ||
          key.toLowerCase().includes("remark") ||
          key.toLowerCase().includes("total") ||
          key === ""
        ) {
          return;
        }

        const componentName = key;
        const rawStatus = row[key];
        const scores = calculateScores(rawStatus);

        if (scores.valid === 1) {
          const point = new Point("smart_city_progress")
            .tag("system", systemName) // System name only
            .tag("protocol", protocolName) // Protocol as separate tag
            .tag("component", componentName)
            .floatField("prep_score", scores.prep)
            .floatField("integ_score", scores.integ)
            .stringField("raw_status", scores.label)
            .timestamp(timestamp);

          writeApi.writePoint(point);
        }
      });
    });

    // Finish Stream
    return new Promise((resolve, reject) => {
      stream.on("end", async () => {
        try {
          await writeApi.flush();
          console.log(`Sync Complete. Processed ${processedRows} rows.`);
          resolve(processedRows);
        } catch (e) {
          console.error("Flush Error:", e);
          reject(e);
        }
      });
      stream.on("error", (err) => reject(err));
    });
  } catch (error) {
    console.error("Request Error:", error.message);
    throw error;
  }
}

// --- SAFETY CHECK & START ---
async function checkConnection() {
  console.log("Checking InfluxDB Connection...");
  try {
    const queryApi = influxDB.getQueryApi(process.env.INFLUX_ORG);

    const query = `from(bucket: "${process.env.INFLUX_BUCKET}") |> range(start: -1m) |> limit(n:1)`;

    await queryApi.collectRows(query);
    console.log("InfluxDB Connection OK");
    return true;
  } catch (e) {
    console.error("InfluxDB Connection Failed:", e.message);
    return false;
  }
}

// --- CRON JOB (Every Midnight) ---
cron.schedule("0 0 * * *", async () => {
  try {
    await syncData("CronJob");
  } catch (e) {}
});

// --- API ROUTES ---
app.get("/api/sync", async (req, res) => {
  try {
    const count = await syncData("Manual Web Trigger");
    res.send(`<h1>Sync Successful: ${count} rows processed.</h1>`);
  } catch (error) {
    res.status(500).send(`Error: ${error.message}`);
  }
});

// Start Server
checkConnection().then((ok) => {
  if (ok) {
    app.listen(PORT, () =>
      console.log(`🚀 Server ready at http://localhost:${PORT}`),
    );
  } else {
    console.error("Database Connection Failed. Check .env");
    process.exit(1);
  }
});
