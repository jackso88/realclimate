"use strict";

/* Formatting and chart settings shared by the dashboard page and the PDF report. */

const MONTHS = ["янв", "фев", "мар", "апр", "май", "июн", "июл", "авг", "сен", "окт", "ноя", "дек"];
const WEEKDAYS = ["пн", "вт", "ср", "чт", "пт", "сб", "вс"];
const COLORS = {
  accent: "#0b7285",
  accentSoft: "rgba(11, 114, 133, 0.18)",
  orange: "#e8590c",
  grey: "#9aa7ad",
};

const numberFormat = new Intl.NumberFormat("ru-RU", { maximumFractionDigits: 2 });
const moneyFormat = new Intl.NumberFormat("ru-RU", { minimumFractionDigits: 2, maximumFractionDigits: 2 });


function formatNumber(value) {
  return value === null || value === undefined ? "—" : numberFormat.format(value);
}

function formatMoney(value) {
  return value === null || value === undefined ? "—" : moneyFormat.format(value);
}

function formatPeriod(isoDate, granularity) {
  const [year, month, day] = isoDate.split("-");
  if (granularity === "month") return `${month}.${year}`;
  if (granularity === "week") return `нед. ${day}.${month}`;
  return `${day}.${month}.${year}`;
}

const baseOptions = {
  responsive: true,
  maintainAspectRatio: false,
  animation: false,
  interaction: { mode: "index", intersect: false },
  plugins: { legend: { position: "bottom" } },
};

function axisTitle(text) {
  return { display: true, text };
}

function salesConfig(series, granularity) {
  const labels = series.points.map((point) => formatPeriod(point.period, granularity));
  return {
    data: {
      labels,
      datasets: [
        { type: "bar", label: "Продано, шт.", data: series.points.map((p) => p.units_sold), backgroundColor: COLORS.accentSoft, borderColor: COLORS.accent, borderWidth: 1, yAxisID: "y" },
        { type: "line", label: "Выручка", data: series.points.map((p) => p.revenue), borderColor: COLORS.orange, backgroundColor: COLORS.orange, tension: 0.2, pointRadius: 2, yAxisID: "y1" },
      ],
    },
    options: {
      ...baseOptions,
      scales: {
        y: { beginAtZero: true, position: "left", title: axisTitle("шт.") },
        y1: { beginAtZero: true, position: "right", grid: { drawOnChartArea: false }, title: axisTitle("выручка") },
      },
    },
  };
}

function pricesConfig(series, granularity) {
  const labels = series.points.map((point) => formatPeriod(point.period, granularity));
  const line = (label, key, color, dashed) => ({
    label, data: series.points.map((p) => p[key]), borderColor: color, backgroundColor: color,
    borderDash: dashed ? [5, 4] : [], tension: 0.2, pointRadius: dashed ? 0 : 2, borderWidth: dashed ? 1 : 2,
  });
  return {
    type: "line",
    data: {
      labels,
      datasets: [
        line("Средняя цена", "avg_price", COLORS.accent, false),
        line("Минимум", "min_price", COLORS.grey, true),
        line("Максимум", "max_price", COLORS.orange, true),
      ],
    },
    options: { ...baseOptions, scales: { y: { title: axisTitle("цена") } } },
  };
}

function scatterConfig(scatter) {
  return {
    type: "scatter",
    data: {
      datasets: [{
        label: "Товары",
        data: scatter.points.map((p) => ({ x: p.avg_price, y: p.units_sold, article: p.article, name: p.name })),
        backgroundColor: COLORS.accent,
        pointRadius: 4,
      }],
    },
    options: {
      ...baseOptions,
      interaction: { mode: "nearest", intersect: true },
      plugins: {
        legend: { display: false },
        tooltip: {
          callbacks: {
            title: (items) => items.map((item) => `${item.raw.article} · ${item.raw.name}`),
            label: (item) => `цена ${formatMoney(item.raw.x)}, продано ${formatNumber(item.raw.y)} шт.`,
          },
        },
      },
      scales: { x: { title: axisTitle("средняя цена") }, y: { beginAtZero: true, title: axisTitle("продано, шт.") } },
    },
  };
}

function seasonConfig(season) {
  const names = season.kind === "month" ? MONTHS : WEEKDAYS;
  const offset = season.kind === "month" ? 1 : 0;
  return {
    data: {
      labels: season.buckets.map((bucket) => names[bucket.key - offset] || String(bucket.key)),
      datasets: [
        { type: "bar", label: "Продано, шт.", data: season.buckets.map((b) => b.units_sold), backgroundColor: COLORS.accentSoft, borderColor: COLORS.accent, borderWidth: 1, yAxisID: "y" },
        { type: "line", label: "Средняя цена", data: season.buckets.map((b) => b.avg_price), borderColor: COLORS.orange, backgroundColor: COLORS.orange, tension: 0.2, pointRadius: 2, yAxisID: "y1" },
      ],
    },
    options: {
      ...baseOptions,
      scales: {
        y: { beginAtZero: true, position: "left", title: axisTitle("шт.") },
        y1: { position: "right", grid: { drawOnChartArea: false }, title: axisTitle("цена") },
      },
    },
  };
}
