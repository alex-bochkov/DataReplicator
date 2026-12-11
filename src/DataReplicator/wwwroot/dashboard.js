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
    const snapshot = document.getElementById("snapshot-control");
    if (snapshot) {
        document.getElementById("snapshot-heading").textContent = initialized ? "Reinitialize" : "Initialize";
        snapshot.disabled = busy;
    }
    document.getElementById("validation-control").disabled = busy || paused || !initialized || reinitialize;
}

showLocalTimes(document);
for (const panel of document.querySelectorAll("[data-refresh-url]")) {
    const warning = document.createElement("p");
    warning.className = "notice error";
    warning.setAttribute("role", "alert");
    warning.hidden = true;
    panel.before(warning);

    async function refresh() {
        if (!document.hidden && !panel.contains(document.activeElement) && !panel.querySelector("details[open]")
            && !window.getSelection()?.toString()) {
            try {
                const response = await fetch(panel.dataset.refreshUrl, {
                    cache: "no-store", signal: AbortSignal.timeout(15000)
                });
                if (!response.ok || response.redirected) throw new Error("Status unavailable");
                panel.innerHTML = await response.text();
                showLocalTimes(panel);
                updateControls(panel);
                warning.hidden = true;
            } catch {
                warning.textContent = "Status could be stale. Retrying the connection. Reload this page if you need to sign in.";
                warning.hidden = false;
            }
        }

        window.setTimeout(refresh, 5000);
    }

    window.setTimeout(refresh, 5000);
}
