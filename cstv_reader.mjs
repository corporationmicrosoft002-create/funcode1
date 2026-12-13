import { createDefaultFetcher, DemoReader, EntityMode, HttpBroadcastReader } from "cs2parser";

const relay = process.argv[2];
const relayUrl = new URL(relay);
if (relayUrl.protocol !== "https:" || relayUrl.username || relayUrl.password || relayUrl.search || relayUrl.hash) {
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
let broadcast;
let archiveAt;

function setMap(name) {
    if (name && name !== mapName) {
        mapName = name;
        roundEnd = undefined;
        matchEnded = false;
        lastSignature = "";
    }
}

reader.on("broadcastsync", (sync) => {
    setMap(sync.map);
});
reader.on("serverinfo", (info) => {
    setMap(info.map_name);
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
    const teams = Array.from(reader.teams).filter((team) => team.teamNumber === 2 || team.teamNumber === 3)
        .sort((a, b) => a.teamNumber - b.teamNumber);
    if (teams.length !== 2 || teams.some((team) => !team.clanName || !Number.isInteger(team.score))) return;
    const scores = teams.map((team) => team.score);
    const finished = (rules.phase === "postgame" || matchEnded) && Math.max(...scores) >= 13
        && scores[0] !== scores[1];
    if (archiveAt && !finished) return;
    const signature = JSON.stringify([mapName, ...teams.map((team) => team.clanName), ...scores, finished]);
    const stamp = Date.now();
    if (signature === lastSignature && stamp - lastSentAt < 25_000) return;
    const recentRound = roundEnd && tick - roundEnd.tick <= 128 ? roundEnd : undefined;
    lastSignature = signature;
    lastSentAt = stamp;
    console.log(JSON.stringify({ map: mapName, teams: teams.map((team) => team.clanName),
        scores, finished, winner: recentRound?.winner, reason: recentRound?.reason, archive_at: archiveAt,
        cursor: { map: mapName, fragment: broadcast.fragment, tick,
            signup: broadcast.sync.signup_fragment, protocol: broadcast.sync.protocol } }));
});

function requestSignal(signal) {
    return signal
        ? AbortSignal.any([signal, AbortSignal.timeout(12_000)])
        : AbortSignal.timeout(12_000);
}

const relayFetcher = createDefaultFetcher(relay, {
    headers: { "User-Agent": "CS2 Matches scoreboard" },
    redirect: "error",
});
try {
    const resume = process.argv[3] ? JSON.parse(process.argv[3]) : null;
    const sync = await relayFetcher.json("sync", requestSignal());
    const sameMap = resume && resume.map === sync.map && resume.signup === sync.signup_fragment
        && resume.protocol === sync.protocol && !sync.token_redirect;
    if (typeof sync.rcvage === "number" && sync.rcvage > 60) {
        if (!sameMap || sync.rcvage > 7200 || sync.tick < resume.tick || sync.fragment < resume.fragment) {
            throw new Error("Relay inactive");
        }
        archiveAt = Math.floor(Date.now() / 1000 - sync.rcvage);
    }
    const behind = resume ? sync.fragment - resume.fragment : 0;
    let cachedFull;
    let resumePath;
    if (!archiveAt && sameMap && behind > 0 && behind <= 50
            && sync.tick >= resume.tick && sync.tick - resume.tick <= 4000) {
        resumePath = `${resume.fragment}/full`;
        try {
            const response = await relayFetcher.bytes(resumePath, requestSignal());
            if (response.ok) {
                cachedFull = response;
                sync.fragment = resume.fragment;
                console.error("CSTV: resuming from a saved keyframe.");
            }
        } catch {
            // A discarded or temporarily inaccessible keyframe must not stop the live feed.
        }
    }
    const fetcher = {
        async json() { return sync; },
        bytes(path, signal) {
            if (cachedFull && path === resumePath) {
                const response = cachedFull;
                cachedFull = undefined;
                return Promise.resolve(response);
            }
            return relayFetcher.bytes(path, requestSignal(signal));
        },
    };
    broadcast = new HttpBroadcastReader(reader, relay, { fetcher,
        deltaThrottle: 400, deltaRetryInterval: 500, maxDeltaRetries: 12 });
    const start = await broadcast.start();
    if (start.status === "ready" && !archiveAt) await broadcast.run();
} catch (error) {
    console.error("CSTV:", error.message);
    process.exitCode = 1;
}
