(() => {
  const latencyEl = document.getElementById("latency");
  const dropRateEl = document.getElementById("dropRate");
  const cmdIntervalEl = document.getElementById("cmdInterval");

  const latencyVal = document.getElementById("latencyVal");
  const dropRateVal = document.getElementById("dropRateVal");
  const cmdIntervalVal = document.getElementById("cmdIntervalVal");

  const statsEl = document.getElementById("stats");
  const eventsEl = document.getElementById("events");
  const canvas = document.getElementById("cluster");
  const ctx = canvas.getContext("2d");

  const N = 5;
  let nodes = [];
  let messages = [];
  let tick = 0;
  let running = true;

  let leaderId = null;
  let elections = 0;
  let committed = 0;
  let partitionTicks = 0;
  let isolatedLeader = null;

  const ackMap = new Map();

  function randElectionTimeout() {
    return tick + 8 + Math.floor(Math.random() * 8);
  }

  function updateLabels() {
    latencyVal.textContent = `${latencyEl.value}`;
    dropRateVal.textContent = `${dropRateEl.value}%`;
    cmdIntervalVal.textContent = `${cmdIntervalEl.value} ticks`;
  }

  function logEvent(text) {
    const li = document.createElement("li");
    li.textContent = `t${tick}: ${text}`;
    eventsEl.prepend(li);
    while (eventsEl.children.length > 14) eventsEl.removeChild(eventsEl.lastChild);
  }

  function layoutNodes() {
    const cx = canvas.width / 2;
    const cy = canvas.height / 2;
    const r = Math.min(canvas.width, canvas.height) * 0.34;
    nodes = Array.from({ length: N }, (_, i) => {
      const a = (i / N) * Math.PI * 2 - Math.PI / 2;
      return {
        id: i,
        x: cx + Math.cos(a) * r,
        y: cy + Math.sin(a) * r,
        state: "follower",
        term: 0,
        votedFor: null,
        electionDue: 0,
        logLen: 0,
        commit: 0,
        votes: new Set(),
        lastBeat: 0
      };
    });

    for (const n of nodes) n.electionDue = randElectionTimeout();
  }

  function reset() {
    tick = 0;
    messages = [];
    leaderId = null;
    elections = 0;
    committed = 0;
    partitionTicks = 0;
    isolatedLeader = null;
    ackMap.clear();
    eventsEl.innerHTML = "";
    layoutNodes();
    logEvent("Cluster booted");
  }

  function node(id) {
    return nodes[id];
  }

  function majority() {
    return Math.floor(N / 2) + 1;
  }

  function dropMessage(from, to) {
    const dropP = Number(dropRateEl.value) / 100;
    if (Math.random() < dropP) return true;

    if (partitionTicks > 0 && isolatedLeader !== null) {
      const touchingLeader = from === isolatedLeader || to === isolatedLeader;
      const crossNode = from !== to;
      if (touchingLeader && crossNode) return true;
    }
    return false;
  }

  function send(from, to, type, payload = {}) {
    if (dropMessage(from, to)) {
      logEvent(`${type} ${from}->${to} dropped`);
      return;
    }

    const base = Number(latencyEl.value);
    const delay = base + Math.floor(Math.random() * (base + 1));
    messages.push({
      from,
      to,
      type,
      payload,
      sentAt: tick,
      arriveAt: tick + delay
    });
  }

  function becomeFollower(n, term) {
    if (term > n.term) {
      n.term = term;
      n.votedFor = null;
    }
    if (n.state !== "follower") n.state = "follower";
    n.votes.clear();
    n.electionDue = randElectionTimeout();

    if (leaderId === n.id && n.state !== "leader") leaderId = null;
  }

  function becomeLeader(n) {
    n.state = "leader";
    leaderId = n.id;
    n.lastBeat = tick;
    n.votedFor = n.id;
    n.electionDue = tick + 100000;
    logEvent(`Node ${n.id} became leader (term ${n.term})`);
    broadcastHeartbeat(n.id);
  }

  function startElection(n) {
    n.state = "candidate";
    n.term += 1;
    n.votedFor = n.id;
    n.votes = new Set([n.id]);
    n.electionDue = randElectionTimeout();
    elections += 1;

    logEvent(`Node ${n.id} started election term ${n.term}`);

    for (const other of nodes) {
      if (other.id === n.id) continue;
      send(n.id, other.id, "RequestVote", { term: n.term, candidateId: n.id });
    }
  }

  function broadcastHeartbeat(leader) {
    const n = node(leader);
    for (const other of nodes) {
      if (other.id === leader) continue;
      send(leader, other.id, "Append", { term: n.term, leaderId: leader, entryId: null });
    }
  }

  function appendEntry(leader) {
    const n = node(leader);
    n.logLen += 1;
    const entryId = n.logLen;
    ackMap.set(entryId, new Set([leader]));
    logEvent(`Leader ${leader} appended entry #${entryId}`);

    for (const other of nodes) {
      if (other.id === leader) continue;
      send(leader, other.id, "Append", { term: n.term, leaderId: leader, entryId });
    }
  }

  function handle(msg) {
    const from = node(msg.from);
    const to = node(msg.to);
    const p = msg.payload;

    if (msg.type === "RequestVote") {
      if (p.term > to.term) becomeFollower(to, p.term);

      let granted = false;
      if (p.term === to.term && (to.votedFor === null || to.votedFor === p.candidateId)) {
        granted = true;
        to.votedFor = p.candidateId;
        to.electionDue = randElectionTimeout();
      }

      send(to.id, from.id, "Vote", { term: to.term, granted });
      return;
    }

    if (msg.type === "Vote") {
      if (to.state !== "candidate") return;
      if (p.term !== to.term || !p.granted) return;
      to.votes.add(from.id);
      if (to.votes.size >= majority()) becomeLeader(to);
      return;
    }

    if (msg.type === "Append") {
      if (p.term < to.term) return;

      becomeFollower(to, p.term);
      leaderId = p.leaderId;
      to.electionDue = randElectionTimeout();

      if (p.entryId && p.entryId > to.logLen) {
        to.logLen = p.entryId;
      }

      send(to.id, p.leaderId, "Ack", { term: to.term, entryId: p.entryId, follower: to.id });
      return;
    }

    if (msg.type === "Ack") {
      if (to.state !== "leader") return;
      if (p.term !== to.term || !p.entryId) return;

      const set = ackMap.get(p.entryId) || new Set([to.id]);
      set.add(p.follower);
      ackMap.set(p.entryId, set);

      if (set.size >= majority() && p.entryId > committed) {
        committed = p.entryId;
        for (const n of nodes) n.commit = Math.min(n.logLen, committed);
        logEvent(`Entry #${p.entryId} committed`);
      }
    }
  }

  function processMessages() {
    const due = messages.filter((m) => m.arriveAt <= tick);
    messages = messages.filter((m) => m.arriveAt > tick);
    for (const m of due) handle(m);
  }

  function tickCluster() {
    tick += 1;
    if (partitionTicks > 0) partitionTicks -= 1;

    processMessages();

    for (const n of nodes) {
      if (n.state !== "leader" && tick >= n.electionDue) startElection(n);
    }

    const leader = leaderId !== null ? node(leaderId) : null;
    if (leader && leader.state === "leader") {
      if (tick - leader.lastBeat >= 3) {
        broadcastHeartbeat(leader.id);
        leader.lastBeat = tick;
      }
      if (tick % Number(cmdIntervalEl.value) === 0) appendEntry(leader.id);
    }

    if (partitionTicks === 0) isolatedLeader = null;
  }

  function draw() {
    ctx.clearRect(0, 0, canvas.width, canvas.height);

    for (let i = 0; i < nodes.length; i++) {
      for (let j = i + 1; j < nodes.length; j++) {
        const a = nodes[i];
        const b = nodes[j];
        ctx.strokeStyle = "rgba(120,150,185,0.22)";
        ctx.lineWidth = 1;
        ctx.beginPath();
        ctx.moveTo(a.x, a.y);
        ctx.lineTo(b.x, b.y);
        ctx.stroke();
      }
    }

    for (const m of messages) {
      const a = node(m.from);
      const b = node(m.to);
      const span = Math.max(1, m.arriveAt - m.sentAt);
      const p = (tick - m.sentAt) / span;
      const x = a.x + (b.x - a.x) * p;
      const y = a.y + (b.y - a.y) * p;

      let color = "#7de8ff";
      if (m.type === "RequestVote" || m.type === "Vote") color = "#ffd16e";
      if (m.type === "Append") color = "#77f0c4";
      if (m.type === "Ack") color = "#ff9bcf";

      ctx.fillStyle = color;
      ctx.beginPath();
      ctx.arc(x, y, 5, 0, Math.PI * 2);
      ctx.fill();
    }

    for (const n of nodes) {
      let fill = "#79b8ff";
      if (n.state === "leader") fill = "#72f3c9";
      if (n.state === "candidate") fill = "#ffc871";

      if (partitionTicks > 0 && isolatedLeader === n.id) {
        fill = "#ff8b8b";
      }

      ctx.fillStyle = fill;
      ctx.beginPath();
      ctx.arc(n.x, n.y, 33, 0, Math.PI * 2);
      ctx.fill();

      ctx.fillStyle = "#06111d";
      ctx.font = "12px ui-sans-serif";
      ctx.textAlign = "center";
      ctx.fillText(`N${n.id}`, n.x, n.y - 3);
      ctx.fillText(`t${n.term}`, n.x, n.y + 13);
      ctx.textAlign = "left";

      ctx.fillStyle = "#9db4d4";
      ctx.fillText(`log:${n.logLen} commit:${n.commit}`, n.x - 42, n.y + 54);
    }

    ctx.fillStyle = "#9ab1d1";
    ctx.font = "12px ui-sans-serif";
    ctx.fillText(`tick: ${tick}`, 16, 18);
  }

  function stat(name, value) {
    return `<div class="stat"><span>${name}</span><strong>${value}</strong></div>`;
  }

  function renderStats() {
    const leaderTerm = leaderId !== null ? node(leaderId).term : "-";

    statsEl.innerHTML = [
      stat("Tick", tick),
      stat("Leader", leaderId !== null ? `N${leaderId}` : "None"),
      stat("Leader term", leaderTerm),
      stat("Committed", committed),
      stat("Elections", elections),
      stat("In-flight msgs", messages.length),
      stat("Partition", partitionTicks > 0 ? `${partitionTicks} ticks` : "No")
    ].join("");
  }

  function loop() {
    if (running) tickCluster();
    draw();
    renderStats();
    setTimeout(loop, 140);
  }

  document.getElementById("toggle").addEventListener("click", (e) => {
    running = !running;
    e.target.textContent = running ? "Pause" : "Resume";
  });

  document.getElementById("partition").addEventListener("click", () => {
    if (leaderId === null) {
      logEvent("No leader to partition");
      return;
    }
    isolatedLeader = leaderId;
    partitionTicks = 18;
    logEvent(`Partitioned leader N${leaderId} for 18 ticks`);
  });

  document.getElementById("heal").addEventListener("click", () => {
    partitionTicks = 0;
    isolatedLeader = null;
    dropRateEl.value = String(Math.max(0, Number(dropRateEl.value) - 5));
    updateLabels();
    logEvent("Network healed and drop rate reduced");
  });

  document.getElementById("reset").addEventListener("click", reset);

  latencyEl.addEventListener("input", updateLabels);
  dropRateEl.addEventListener("input", updateLabels);
  cmdIntervalEl.addEventListener("input", updateLabels);

  updateLabels();
  reset();
  loop();
})();
