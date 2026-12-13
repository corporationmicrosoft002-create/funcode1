import { DemoReader, EntityMode } from "cs2parser";

const relay = process.argv[2];
if (relay !== "https://cstv.fragnet.net/a" && relay !== "https://cstv.fragnet.net/b") {
    throw new Error("Unexpected CSTV relay");
}

const reader = new DemoReader({ entities: EntityMode.GAMEPLAY });
const reasons = new Map([[1, "exploded"], [7, "defused"], [8, "eliminated"],
    [9, "eliminated"], [12, "timeout"]]);
let mapName = "";
let lastSignature = "";
let lastSentAt = 0;
let roundEnd;
let matchEnded = false;

reader.on("broadcastsync", (sync) => {
    mapName = sync.map || "";
});
reader.on("serverinfo", (info) => {
    mapName = info.map_name || mapName;
});
reader.gameEvents.on("round_end", (event) => {
    roundEnd = { tick: reader.currentTick, winner: event.winner, reason: reasons.get(event.reason) };
});
reader.gameEvents.on("cs_win_panel_match", () => {
    matchEnded = true;
});

reader.on("tickend", (tick) => {
    const rules = reader.gameRules;
    if (!mapName || !rules || rules.isWarmup || rules.phase === "unknown") return;
    const teams = reader.teams.filter((team) => team.teamNumber === 2 || team.teamNumber === 3)
        .sort((a, b) => a.teamNumber - b.teamNumber);
    if (teams.length !== 2 || teams.some((team) => !team.clanName || !Number.isInteger(team.score))) return;
    const scores = teams.map((team) => team.score);
    const finished = (rules.phase === "postgame" || matchEnded) && Math.max(...scores) >= 13
        && scores[0] !== scores[1];
    const signature = JSON.stringify([mapName, ...teams.map((team) => team.clanName), ...scores, finished]);
    const stamp = Date.now();
    if (signature === lastSignature && stamp - lastSentAt < 25_000) return;
    const recentRound = roundEnd && tick - roundEnd.tick <= 128 ? roundEnd : undefined;
    lastSignature = signature;
    lastSentAt = stamp;
    console.log(JSON.stringify({ map: mapName, teams: teams.map((team) => team.clanName),
        scores, finished, winner: recentRound?.winner, reason: recentRound?.reason }));
});

async function fetchRelay(url, options) {
    const signal = options?.signal
        ? AbortSignal.any([options.signal, AbortSignal.timeout(12_000)])
        : AbortSignal.timeout(12_000);
    const response = await fetch(url, { ...options, signal });
    if (new URL(url).pathname.endsWith("/sync") && response.ok) {
        const payload = await response.clone().json();
        if (typeof payload.rcvage !== "number" || payload.rcvage > 60) {
            throw new Error("Relay inactive");
        }
    }
    return response;
}

try {
    await reader.parseHttpBroadcast(relay, { fetcher: fetchRelay });
} catch (error) {
    console.error("CSTV:", error.message);
    process.exitCode = 1;
}
