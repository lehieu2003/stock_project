const DATA_ROOT = "../dashboard/data";
const DATASETS = {
  price: "price_trends.json",
  ticker: "ticker_sentiment.json",
  topic: "topic_sentiment.json",
  abnormal: "abnormal_volume.json",
  sector: "sector_performance.json",
};

const state = {
  data: {
    price: [],
    ticker: [],
    topic: [],
    abnormal: [],
    sector: [],
  },
  filters: {
    ticker: "all",
    topic: "all",
    sentiment: "all",
  },
};

const els = {
  dataStatus: document.querySelector("#dataStatus"),
  lastRefresh: document.querySelector("#lastRefresh"),
  tickerFilter: document.querySelector("#tickerFilter"),
  topicFilter: document.querySelector("#topicFilter"),
  sentimentFilter: document.querySelector("#sentimentFilter"),
  priceRows: document.querySelector("#priceRows"),
  newsRows: document.querySelector("#newsRows"),
  topicRows: document.querySelector("#topicRows"),
  avgScore: document.querySelector("#avgScore"),
  priceCaption: document.querySelector("#priceCaption"),
  sentimentCaption: document.querySelector("#sentimentCaption"),
  priceCanvas: document.querySelector("#priceCanvas"),
  sentimentCanvas: document.querySelector("#sentimentCanvas"),
  topicHeat: document.querySelector("#topicHeat"),
  sectorList: document.querySelector("#sectorList"),
  tableCount: document.querySelector("#tableCount"),
  sentimentTable: document.querySelector("#sentimentTable"),
};

async function loadData() {
  const entries = await Promise.all(
    Object.entries(DATASETS).map(async ([key, file]) => {
      const response = await fetch(`${DATA_ROOT}/${file}`, { cache: "no-store" });
      if (!response.ok) {
        throw new Error(`${file}: ${response.status}`);
      }
      return [key, await response.json()];
    }),
  );

  for (const [key, records] of entries) {
    state.data[key] = Array.isArray(records) ? records : [];
  }
}

function initFilters() {
  const tickers = uniqueSorted(state.data.ticker.map((row) => row.ticker).filter(Boolean));
  const topics = uniqueSorted(state.data.topic.map((row) => row.topic_name).filter(Boolean));
  fillSelect(els.tickerFilter, "all", "All tickers", tickers);
  fillSelect(els.topicFilter, "all", "All topics", topics);

  els.tickerFilter.addEventListener("change", () => {
    state.filters.ticker = els.tickerFilter.value;
    render();
  });
  els.topicFilter.addEventListener("change", () => {
    state.filters.topic = els.topicFilter.value;
    render();
  });
  els.sentimentFilter.addEventListener("change", () => {
    state.filters.sentiment = els.sentimentFilter.value;
    render();
  });
}

function fillSelect(select, allValue, allLabel, values) {
  select.replaceChildren();
  select.append(new Option(allLabel, allValue));
  for (const value of values) {
    select.append(new Option(value, value));
  }
}

function render() {
  const tickerRows = filterTickerRows();
  const topicRows = filterTopicRows();
  const priceRows = filterPriceRows();
  const avgTickerScore = average(tickerRows.map((row) => number(row.ticker_sentiment_score)));

  els.priceRows.textContent = formatNumber(priceRows.length);
  els.newsRows.textContent = formatNumber(tickerRows.length);
  els.topicRows.textContent = formatNumber(topicRows.length);
  els.avgScore.textContent = avgTickerScore.toFixed(3);
  els.priceCaption.textContent = state.filters.ticker === "all" ? "all tracked tickers" : state.filters.ticker;
  els.sentimentCaption.textContent = `${tickerRows.length} filtered rows`;
  els.tableCount.textContent = `${tickerRows.length} rows`;

  drawPriceChart(els.priceCanvas, priceRows);
  drawSentimentChart(els.sentimentCanvas, tickerRows);
  renderTopicHeat(topicRows);
  renderSectorList(state.data.sector);
  renderTable(tickerRows);
}

function filterTickerRows() {
  return state.data.ticker
    .filter((row) => state.filters.ticker === "all" || row.ticker === state.filters.ticker)
    .filter((row) => state.filters.sentiment === "all" || row.ticker_sentiment_label === state.filters.sentiment)
    .sort((a, b) => new Date(b.time_published) - new Date(a.time_published));
}

function filterTopicRows() {
  return state.data.topic.filter((row) => state.filters.topic === "all" || row.topic_name === state.filters.topic);
}

function filterPriceRows() {
  return state.data.price
    .filter((row) => state.filters.ticker === "all" || row.ticker === state.filters.ticker)
    .sort((a, b) => new Date(a.date_value) - new Date(b.date_value));
}

function drawPriceChart(canvas, rows) {
  const ctx = canvas.getContext("2d");
  const width = canvas.width;
  const height = canvas.height;
  clearCanvas(ctx, width, height);
  drawGrid(ctx, width, height);

  if (!rows.length) {
    drawEmptyCanvas(ctx, width, height, "No price rows");
    return;
  }

  const pad = { left: 58, right: 28, top: 28, bottom: 48 };
  const values = rows.map((row) => number(row.close));
  const min = Math.min(...values);
  const max = Math.max(...values);
  const span = max - min || 1;

  ctx.strokeStyle = "#d7ff4f";
  ctx.lineWidth = 3;
  ctx.beginPath();
  rows.forEach((row, index) => {
    const x = scale(index, 0, Math.max(rows.length - 1, 1), pad.left, width - pad.right);
    const y = scale(number(row.close), min - span * 0.08, max + span * 0.08, height - pad.bottom, pad.top);
    if (index === 0) ctx.moveTo(x, y);
    else ctx.lineTo(x, y);
  });
  ctx.stroke();

  rows.forEach((row, index) => {
    const x = scale(index, 0, Math.max(rows.length - 1, 1), pad.left, width - pad.right);
    const y = scale(number(row.close), min - span * 0.08, max + span * 0.08, height - pad.bottom, pad.top);
    ctx.fillStyle = number(row.intraday_change) >= 0 ? "#43d9ad" : "#ff6b6b";
    ctx.beginPath();
    ctx.arc(x, y, 5, 0, Math.PI * 2);
    ctx.fill();
  });

  ctx.fillStyle = "#a9aa9f";
  ctx.font = "16px Trebuchet MS";
  ctx.fillText(`min ${formatMoney(min)}`, 18, height - 24);
  ctx.fillText(`max ${formatMoney(max)}`, 18, 34);
}

function drawSentimentChart(canvas, rows) {
  const ctx = canvas.getContext("2d");
  const width = canvas.width;
  const height = canvas.height;
  clearCanvas(ctx, width, height);
  drawGrid(ctx, width, height);

  if (!rows.length) {
    drawEmptyCanvas(ctx, width, height, "No sentiment rows");
    return;
  }

  const buckets = [
    ["Bearish", 0],
    ["Somewhat-Bearish", 0],
    ["Neutral", 0],
    ["Somewhat-Bullish", 0],
    ["Bullish", 0],
  ];
  const bucketMap = new Map(buckets);
  rows.forEach((row) => {
    const label = row.ticker_sentiment_label || "Neutral";
    bucketMap.set(label, (bucketMap.get(label) || 0) + 1);
  });

  const values = buckets.map(([label]) => bucketMap.get(label) || 0);
  const max = Math.max(...values, 1);
  const pad = { left: 40, right: 28, top: 28, bottom: 58 };
  const barGap = 14;
  const barWidth = (width - pad.left - pad.right - barGap * (buckets.length - 1)) / buckets.length;

  buckets.forEach(([label], index) => {
    const value = bucketMap.get(label) || 0;
    const x = pad.left + index * (barWidth + barGap);
    const barHeight = scale(value, 0, max, 0, height - pad.top - pad.bottom);
    const y = height - pad.bottom - barHeight;
    ctx.fillStyle = sentimentColor(label);
    ctx.fillRect(x, y, barWidth, barHeight);
    ctx.fillStyle = "#f4f1e8";
    ctx.font = "18px Georgia";
    ctx.fillText(String(value), x, y - 8);
    ctx.save();
    ctx.translate(x + 6, height - 12);
    ctx.rotate(-Math.PI / 7);
    ctx.fillStyle = "#a9aa9f";
    ctx.font = "13px Trebuchet MS";
    ctx.fillText(label.replace("Somewhat-", "S-"), 0, 0);
    ctx.restore();
  });
}

function renderTopicHeat(rows) {
  const grouped = groupAverage(rows, "topic_name", "overall_sentiment_score");
  const ranked = grouped.sort((a, b) => b.count - a.count || b.average - a.average).slice(0, 10);
  if (!ranked.length) {
    els.topicHeat.innerHTML = `<div class="empty-state">No topic rows</div>`;
    return;
  }
  els.topicHeat.innerHTML = ranked
    .map((row) => {
      const magnitude = Math.min(Math.abs(row.average), 1);
      const width = Math.max(3, magnitude * 50);
      const offset = row.average >= 0 ? 50 : 50 - width;
      const scoreClass = row.average >= 0 ? "score-positive" : "score-negative";
      const barClass = row.average >= 0 ? "bar-positive" : "bar-negative";
      return `
        <div class="topic-row">
          <span>
            <strong>${escapeHtml(row.key)}</strong>
            <small>${row.count} signals</small>
          </span>
          <span class="bar-track" title="Average sentiment: ${row.average.toFixed(3)}">
            <span class="bar-zero"></span>
            <span class="bar-fill ${barClass}" style="left:${offset}%; width:${width}%"></span>
          </span>
          <span class="${scoreClass}">${row.average.toFixed(3)}</span>
        </div>
      `;
    })
    .join("");
}

function renderSectorList(rows) {
  if (!rows.length) {
    els.sectorList.innerHTML = `<div class="empty-state">No sector rows</div>`;
    return;
  }
  els.sectorList.innerHTML = rows
    .slice()
    .sort((a, b) => Math.abs(number(b.avg_intraday_change)) - Math.abs(number(a.avg_intraday_change)))
    .slice(0, 8)
    .map((row) => {
      const sector = row.sector || "Unclassified";
      const industry = row.industry || "Unclassified";
      const score = number(row.avg_intraday_change);
      return `
        <div class="sector-row">
          <strong>${escapeHtml(sector)}</strong>
          <span>${escapeHtml(industry)}</span>
          <span class="${score >= 0 ? "score-positive" : "score-negative"}">${score.toFixed(2)}</span>
        </div>
      `;
    })
    .join("");
}

function renderTable(rows) {
  const visibleRows = rows.slice(0, 80);
  if (!visibleRows.length) {
    els.sentimentTable.innerHTML = `<tr><td colspan="6">No rows match the current filters.</td></tr>`;
    return;
  }
  els.sentimentTable.innerHTML = visibleRows
    .map((row) => {
      const label = row.ticker_sentiment_label || "Neutral";
      return `
        <tr>
          <td><strong>${escapeHtml(row.ticker || "--")}</strong></td>
          <td>${formatDate(row.time_published)}</td>
          <td>${escapeHtml(row.source || "--")}</td>
          <td><span class="label-pill ${labelClass(label)}">${escapeHtml(label)}</span></td>
          <td class="${number(row.ticker_sentiment_score) >= 0 ? "score-positive" : "score-negative"}">${number(row.ticker_sentiment_score).toFixed(3)}</td>
          <td>${number(row.relevance_score).toFixed(3)}</td>
        </tr>
      `;
    })
    .join("");
}

function groupAverage(rows, keyField, valueField) {
  const grouped = new Map();
  rows.forEach((row) => {
    const key = row[keyField] || "Unclassified";
    const value = number(row[valueField]);
    const current = grouped.get(key) || { key, total: 0, count: 0 };
    current.total += value;
    current.count += 1;
    grouped.set(key, current);
  });
  return [...grouped.values()].map((row) => ({
    key: row.key,
    count: row.count,
    average: row.count ? row.total / row.count : 0,
  }));
}

function clearCanvas(ctx, width, height) {
  ctx.clearRect(0, 0, width, height);
  ctx.fillStyle = "#10130f";
  ctx.fillRect(0, 0, width, height);
}

function drawGrid(ctx, width, height) {
  ctx.strokeStyle = "rgba(244, 241, 232, 0.075)";
  ctx.lineWidth = 1;
  for (let x = 0; x <= width; x += 56) {
    ctx.beginPath();
    ctx.moveTo(x, 0);
    ctx.lineTo(x, height);
    ctx.stroke();
  }
  for (let y = 0; y <= height; y += 56) {
    ctx.beginPath();
    ctx.moveTo(0, y);
    ctx.lineTo(width, y);
    ctx.stroke();
  }
}

function drawEmptyCanvas(ctx, width, height, text) {
  ctx.fillStyle = "#a9aa9f";
  ctx.font = "20px Georgia";
  ctx.textAlign = "center";
  ctx.fillText(text, width / 2, height / 2);
  ctx.textAlign = "left";
}

function scale(value, inMin, inMax, outMin, outMax) {
  if (inMax === inMin) return (outMin + outMax) / 2;
  return outMin + ((value - inMin) * (outMax - outMin)) / (inMax - inMin);
}

function average(values) {
  const clean = values.filter((value) => Number.isFinite(value));
  if (!clean.length) return 0;
  return clean.reduce((total, value) => total + value, 0) / clean.length;
}

function number(value) {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : 0;
}

function uniqueSorted(values) {
  return [...new Set(values)].sort((a, b) => a.localeCompare(b));
}

function formatNumber(value) {
  return new Intl.NumberFormat("en-US").format(value);
}

function formatMoney(value) {
  return new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    maximumFractionDigits: 2,
  }).format(value);
}

function formatDate(value) {
  if (!value) return "--";
  return new Intl.DateTimeFormat("en-US", {
    month: "short",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
  }).format(new Date(value));
}

function sentimentColor(label) {
  if (label.includes("Bearish")) return "#ff6b6b";
  if (label.includes("Bullish")) return "#43d9ad";
  return "#a9aa9f";
}

function labelClass(label) {
  if (label.includes("Bearish")) return "label-bearish";
  if (label.includes("Bullish")) return "label-bullish";
  return "label-neutral";
}

function escapeHtml(value) {
  return String(value).replace(/[&<>"']/g, (char) => {
    const entities = {
      "&": "&amp;",
      "<": "&lt;",
      ">": "&gt;",
      '"': "&quot;",
      "'": "&#039;",
    };
    return entities[char];
  });
}

async function main() {
  try {
    await loadData();
    initFilters();
    render();
    els.dataStatus.textContent = "Mart exports loaded";
    els.lastRefresh.textContent = new Date().toLocaleString();
  } catch (error) {
    els.dataStatus.textContent = "Data load failed";
    els.lastRefresh.textContent = error.message;
    document.body.classList.add("load-failed");
  }
}

main();
