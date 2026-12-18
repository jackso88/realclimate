"use strict";

/* PDF report page. The server writes every figure into the page, so drawing is
 * synchronous: the browser prints as soon as the page has loaded. */

const reportData = JSON.parse(document.getElementById("report-data").textContent);
const byId = (id) => document.getElementById(id);

/** Fixed-size charts: a printed page has no window to respond to. */
function drawReportChart(id, config, hasData) {
  const canvas = byId(id);
  const empty = canvas.parentElement.querySelector(".empty");
  canvas.hidden = !hasData;
  empty.hidden = hasData;
  if (!hasData) return;
  if (typeof Chart === "undefined") {
    empty.textContent = "Библиотека графиков не загружена";
    empty.hidden = false;
    canvas.hidden = true;
    return;
  }
  Chart.defaults.font.family = '"Liberation Sans", "DejaVu Sans", Arial, sans-serif';
  new Chart(canvas, {
    ...config,
    options: { ...config.options, responsive: false, animation: false, devicePixelRatio: 2 },
  });
}

function renderReport(data) {
  byId("generated").textContent = `Сформирован ${data.generated_at}`;
  byId("filters").replaceChildren(...data.filters.map((line) => {
    const item = document.createElement("li");
    item.textContent = line;
    return item;
  }));
  byId("sum-units").textContent = formatNumber(data.sales.total_units);
  byId("sum-revenue").textContent = formatMoney(data.sales.total_revenue);
  byId("sum-correlation").textContent = data.scatter.correlation === null ? "—" : formatNumber(data.scatter.correlation);
  byId("sum-products").textContent = formatNumber(data.products_count);

  drawReportChart("chart-sales", salesConfig(data.sales, data.granularity), data.sales.points.length > 0);
  drawReportChart("chart-prices", pricesConfig(data.prices, data.granularity), data.prices.points.length > 0);
  drawReportChart("chart-scatter", scatterConfig(data.scatter), data.scatter.points.length > 0);
  drawReportChart("chart-season-month", seasonConfig(data.season_month), data.season_month.buckets.length > 0);
  drawReportChart("chart-season-weekday", seasonConfig(data.season_weekday), data.season_weekday.buckets.length > 0);

  const top = data.scatter.points.slice(0, 10);
  byId("top-empty").hidden = top.length > 0;
  byId("top-table").hidden = top.length === 0;
  byId("top-table").querySelector("tbody").replaceChildren(...top.map((point) => {
    const row = document.createElement("tr");
    const cells = [
      [point.article, ""],
      [point.name, ""],
      [formatMoney(point.avg_price), "num"],
      [formatNumber(point.units_sold), "num"],
    ];
    for (const [text, className] of cells) {
      const cell = document.createElement("td");
      cell.textContent = text;
      if (className) cell.className = className;
      row.append(cell);
    }
    return row;
  }));
}

renderReport(reportData);
