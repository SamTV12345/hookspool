"use strict";

const conn = document.getElementById("conn");
const notice = document.getElementById("notice");
const onDashboard = () => document.getElementById("live");

function connect(delay) {
  const ws = new WebSocket(`${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/ws`);
  ws.onopen = () => {
    delay = 500;
    conn.textContent = "live";
    conn.className = "on";
  };
  ws.onmessage = (event) => {
    // Vom Server mit templ gerendert und escaped.
    const next = new DOMParser().parseFromString(event.data, "text/html").getElementById("live");
    if (next) onDashboard().replaceWith(next);
  };
  ws.onclose = () => {
    conn.textContent = "getrennt";
    conn.className = "off";
    setTimeout(() => connect(Math.min(delay * 2, 10000)), delay);
  };
}

// Knöpfe ohne Neuladen der Übersicht; auf der Detailseite normal absenden.
document.addEventListener("submit", async (event) => {
  if (!onDashboard()) return;
  event.preventDefault();
  notice.hidden = true;
  try {
    const res = await fetch(event.target.action, { method: "POST" });
    if (!res.ok) throw new Error(await res.text());
  } catch (err) {
    notice.textContent = err.message;
    notice.hidden = false;
    setTimeout(() => (notice.hidden = true), 5000);
  }
});

if (onDashboard()) connect(500);
