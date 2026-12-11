function showLocalTimes(root) {
    for (const time of root.querySelectorAll("time[datetime]")) {
        const date = new Date(time.dateTime);
        if (!Number.isNaN(date.getTime())) {
            time.title = time.dateTime;
            time.textContent = date.toLocaleString();
        }
    }
}

function updateControls(panel) {
    const state = panel.querySelector("[data-control-state]")?.dataset;
    if (!state) {
        return;
    }

    const busy = state.busy === "true";
    const paused = state.paused === "true";
    const initialized = state.initialized === "true";
    const reinitialize = state.reinitialize === "true";
    const pause = document.getElementById("pause-control");
    pause.value = paused ? "Resume" : "Pause";
    pause.textContent = pause.value;
    pause.disabled = busy || (paused && reinitialize);
    document.getElementById("snapshot-heading").textContent = initialized ? "Reinitialize" : "Initialize";
    document.getElementById("snapshot-control").disabled = busy;
    document.getElementById("validation-control").disabled = busy || paused || !initialized || reinitialize;
}

showLocalTimes(document);
for (const panel of document.querySelectorAll("[data-refresh-url]")) {
    async function refresh() {
        if (!document.hidden && !panel.contains(document.activeElement) && !window.getSelection()?.toString()) {
            try {
                const response = await fetch(panel.dataset.refreshUrl, { cache: "no-store" });
                if (response.ok && !response.redirected) {
                    panel.innerHTML = await response.text();
                    showLocalTimes(panel);
                    updateControls(panel);
                }
            } catch {
                // The next poll can recover from a temporary connection failure.
            }
        }

        window.setTimeout(refresh, 5000);
    }

    window.setTimeout(refresh, 5000);
}
