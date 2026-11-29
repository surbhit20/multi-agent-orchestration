// 3D spectator view for a distributed Mafia game.
//
// Every visual change is driven by one game event (the same JSON records the
// agents exchange over Kafka). Live mode streams them from viz/serve.py; replay
// mode plays back assets/recording.json with long silences shortened.
import * as THREE from "three";

const GOD = "Game";
const REDUCED_MOTION = matchMedia("(prefers-reduced-motion: reduce)").matches;
const PLAYER_COLORS = ["#3fb7a6", "#ef7d5b", "#9b7be0", "#4aa3e8", "#a6c94a", "#e06c9f", "#e8b04a", "#8fa1b3"];
const $ = (id) => document.getElementById(id);

// ---------------------------------------------------------------------------
// Scene
// ---------------------------------------------------------------------------
const stage = $("stage");
const renderer = new THREE.WebGLRenderer({ antialias: true });
renderer.setPixelRatio(Math.min(devicePixelRatio, 2));
renderer.shadowMap.enabled = true;
renderer.shadowMap.type = THREE.PCFSoftShadowMap;
renderer.outputColorSpace = THREE.SRGBColorSpace;
renderer.toneMapping = THREE.ACESFilmicToneMapping;
stage.appendChild(renderer.domElement);

const scene = new THREE.Scene();
scene.background = new THREE.Color("#0b1020");
scene.fog = new THREE.Fog("#0b1020", 14, 30);

const camera = new THREE.PerspectiveCamera(42, 1, 0.1, 100);
const lookTarget = new THREE.Vector3(0, 1.55, 0);
const focus = new THREE.Vector3(0, 1.55, 0);

const DAY = { hemiSky: "#ffe7c2", hemiGround: "#20180f", hemi: 0.55, lamp: 95, lampColor: "#ffd9a0", fill: 0.35 };
const NIGHT = { hemiSky: "#3b4f9a", hemiGround: "#05070f", hemi: 0.22, lamp: 18, lampColor: "#8fa8ff", fill: 0.12 };
const hemi = new THREE.HemisphereLight(DAY.hemiSky, DAY.hemiGround, DAY.hemi);
scene.add(hemi);
const lamp = new THREE.SpotLight(DAY.lampColor, DAY.lamp, 18, Math.PI / 4.2, 0.55, 1.6);
lamp.position.set(0, 7.5, 0.5);
lamp.target.position.set(0, 0.9, 0);
lamp.castShadow = true;
lamp.shadow.mapSize.set(1024, 1024);
scene.add(lamp, lamp.target);
const fill = new THREE.DirectionalLight("#9fb4ff", DAY.fill);
fill.position.set(-6, 5, 8);
scene.add(fill);
let lightMix = 0; // 0 = day, 1 = night
let lightMixTarget = 0;

// floor, rug, table
const floor = new THREE.Mesh(new THREE.CircleGeometry(16, 64), new THREE.MeshStandardMaterial({ color: "#151a2b", roughness: 0.95 }));
floor.rotation.x = -Math.PI / 2;
floor.receiveShadow = true;
scene.add(floor);
const rug = new THREE.Mesh(new THREE.CircleGeometry(5.2, 64), new THREE.MeshStandardMaterial({ color: "#3a2330", roughness: 1 }));
rug.rotation.x = -Math.PI / 2;
rug.position.y = 0.01;
rug.receiveShadow = true;
scene.add(rug);

const wood = new THREE.MeshStandardMaterial({ color: "#6b4a2f", roughness: 0.6, metalness: 0.05 });
const tableTop = new THREE.Mesh(new THREE.CylinderGeometry(2.3, 2.3, 0.14, 72), wood);
tableTop.position.y = 1.05;
tableTop.castShadow = tableTop.receiveShadow = true;
const tableLeg = new THREE.Mesh(new THREE.CylinderGeometry(0.28, 0.5, 1.0, 24), wood);
tableLeg.position.y = 0.5;
tableLeg.castShadow = true;
scene.add(tableTop, tableLeg);

// The event log: a ring of tiles in the middle of the table. Each event lights the next tile.
const LOG_TILES = 36;
const logTiles = [];
for (let i = 0; i < LOG_TILES; i++) {
  const a = (i / LOG_TILES) * Math.PI * 2;
  const mat = new THREE.MeshStandardMaterial({ color: "#2a2f3d", emissive: "#000000", roughness: 0.4 });
  const tile = new THREE.Mesh(new THREE.BoxGeometry(0.16, 0.05, 0.08), mat);
  tile.position.set(Math.cos(a) * 1.15, 1.145, Math.sin(a) * 1.15);
  tile.rotation.y = -a;
  scene.add(tile);
  logTiles.push({ mat, glow: 0, color: new THREE.Color("#000") });
}
let logCursor = 0;
function lightLogTile(hex) {
  const t = logTiles[logCursor % LOG_TILES];
  t.color.set(hex);
  t.glow = 1;
  logCursor++;
}

// ---------------------------------------------------------------------------
// Names: the agents call each other "Player 3"; viewers see first names instead.
// The cast is picked from the game id, so one game always shows the same names.
// ---------------------------------------------------------------------------
const NAME_POOL = ["Ava", "Leo", "Maya", "Noah", "Zara", "Kai", "Iris", "Omar", "Nina", "Theo", "Luca", "Ruby",
  "Ezra", "Mila", "Jonah", "Tara", "Felix", "Aria", "Hugo", "Lena", "Sami", "Rosa", "Milo", "Esme", "Arjun",
  "Priya", "Kenji", "Yara", "Dario", "Nora", "Ines", "Rafael", "Suki", "Elio", "Freya", "Tomas"];
const names = {};

function pickNames(count, gameId) {
  let h = 2166136261; // FNV-1a hash of the game id seeds a small PRNG
  for (const c of String(gameId || Math.random())) h = Math.imul(h ^ c.charCodeAt(0), 16777619);
  const rand = () => ((h = Math.imul(h ^ (h >>> 15), 2246822507) ^ Math.imul(h ^ (h >>> 13), 3266489909)) >>> 0) / 4294967296;
  const pool = [...NAME_POOL];
  for (let i = pool.length - 1; i > 0; i--) { const j = Math.floor(rand() * (i + 1)); [pool[i], pool[j]] = [pool[j], pool[i]]; }
  for (const k of Object.keys(names)) delete names[k];
  for (let i = 0; i < count; i++) names[`Player ${i}`] = pool[i];
}
const nameOf = (id) => names[id] || id;
const rename = (text) => String(text).replace(/\bPlayer (\d+)\b/g, (m, d) => names[`Player ${d}`] || m);

// ---------------------------------------------------------------------------
// Role cards: one on the table in front of each player, face down until shown.
// ---------------------------------------------------------------------------
function cardTexture(draw) {
  const c = document.createElement("canvas");
  c.width = 256; c.height = 360;
  const g = c.getContext("2d");
  draw(g, c.width, c.height);
  const tex = new THREE.CanvasTexture(c);
  tex.colorSpace = THREE.SRGBColorSpace;
  tex.anisotropy = 8;
  return tex;
}
function roundRect(g, x, y, w, h, r) { g.beginPath(); g.roundRect(x, y, w, h, r); }
const CARD_FONT = "'EB Garamond', Georgia, 'Times New Roman', serif";
// Drawn on first use, after the web fonts have loaded, so the canvas text uses EB Garamond.
const makeCardBack = () => cardTexture((g, w, h) => {
  g.fillStyle = "#1c2440"; roundRect(g, 0, 0, w, h, 22); g.fill();
  g.strokeStyle = "#f2b45c"; g.lineWidth = 6; roundRect(g, 14, 14, w - 28, h - 28, 14); g.stroke();
  g.strokeStyle = "rgba(242,180,92,.28)"; g.lineWidth = 2;
  for (let i = -h; i < w + h; i += 26) { g.beginPath(); g.moveTo(i, 24); g.lineTo(i + h, h - 24); g.stroke(); g.beginPath(); g.moveTo(i + h, 24); g.lineTo(i, h - 24); g.stroke(); }
  g.fillStyle = "#1c2440"; g.beginPath(); g.arc(w / 2, h / 2, 52, 0, Math.PI * 2); g.fill();
  g.strokeStyle = "#f2b45c"; g.lineWidth = 4; g.stroke();
  g.fillStyle = "#f2b45c"; g.font = `500 78px ${CARD_FONT}`; g.textAlign = "center"; g.textBaseline = "middle"; g.fillText("?", w / 2, h / 2 + 2);
});
function roleFace(label, bg, ink, glyph) {
  return cardTexture((g, w, h) => {
    g.fillStyle = bg; roundRect(g, 0, 0, w, h, 22); g.fill();
    g.strokeStyle = ink; g.lineWidth = 5; roundRect(g, 14, 14, w - 28, h - 28, 14); g.stroke();
    g.fillStyle = ink; g.textAlign = "center"; g.textBaseline = "middle";
    glyph(g, w / 2, h / 2 - 34);
    g.font = `500 42px ${CARD_FONT}`;
    if ("letterSpacing" in g) g.letterSpacing = "3px";
    g.fillText(label, w / 2, h - 70);
  });
}
const makeCardFaces = () => ({
  Mafia: roleFace("MAFIA", "#3a0d12", "#ff6b6f", (g, x, y) => {
    // a simple mask
    g.beginPath(); g.ellipse(x, y, 74, 44, 0, 0, Math.PI * 2); g.fill();
    g.fillStyle = "#3a0d12";
    g.beginPath(); g.ellipse(x - 30, y - 4, 20, 12, -0.2, 0, Math.PI * 2); g.fill();
    g.beginPath(); g.ellipse(x + 30, y - 4, 20, 12, 0.2, 0, Math.PI * 2); g.fill();
  }),
  Civilian: roleFace("CIVILIAN", "#eef2fb", "#2f5fd0", (g, x, y) => {
    // a simple house
    g.beginPath(); g.moveTo(x - 66, y + 2); g.lineTo(x, y - 58); g.lineTo(x + 66, y + 2); g.closePath(); g.fill();
    g.fillRect(x - 48, y, 96, 62);
    g.fillStyle = "#eef2fb"; g.fillRect(x - 14, y + 22, 28, 40);
  }),
});
let cardArt = null;
const getCardArt = () => (cardArt ??= { back: makeCardBack(), faces: makeCardFaces() });
const CARD_PLANE = new THREE.PlaneGeometry(0.54, 0.76);

function addCard(angle) {
  // Cards lie flat, text facing the camera side, so every card reads upright on screen.
  const group = new THREE.Group();
  group.position.set(Math.cos(angle) * 1.78, 1.13, Math.sin(angle) * 1.78);
  const back = new THREE.Mesh(CARD_PLANE, new THREE.MeshStandardMaterial({ map: getCardArt().back, roughness: 0.6 }));
  back.rotation.x = -Math.PI / 2;
  back.position.y = 0.002;
  const front = new THREE.Mesh(CARD_PLANE, new THREE.MeshStandardMaterial({ color: "#555", roughness: 0.6 }));
  front.rotation.x = Math.PI / 2;
  front.position.y = -0.002;
  back.castShadow = true;
  group.add(back, front);
  scene.add(group);
  return { group, front, flip: 0, flipTarget: 0 };
}

// ---------------------------------------------------------------------------
// Arms and gestures. Each arm is shoulder -> elbow -> hand. Gestures say where
// the hand should be (in the figure's own space: +z faces the table, +y is up)
// and a two-bone solver bends the elbow to get it there.
// ---------------------------------------------------------------------------
const UPPER = 0.3, FORE = 0.3;
function makeArm(side, mat) {
  const shoulder = new THREE.Object3D();
  shoulder.position.set(side * 0.36, 1.36, 0);
  const upper = new THREE.Mesh(new THREE.CapsuleGeometry(0.085, UPPER - 0.12, 4, 10), mat);
  upper.rotation.x = Math.PI / 2;
  upper.position.z = UPPER / 2;
  const elbow = new THREE.Object3D();
  elbow.position.z = UPPER;
  const fore = new THREE.Mesh(new THREE.CapsuleGeometry(0.075, FORE - 0.12, 4, 10), mat);
  fore.rotation.x = Math.PI / 2;
  fore.position.z = FORE / 2;
  const hand = new THREE.Mesh(new THREE.SphereGeometry(0.1, 14, 10), mat);
  hand.position.z = FORE;
  for (const m of [upper, fore, hand]) m.castShadow = true;
  elbow.add(fore, hand);
  shoulder.add(upper, elbow);
  return { side, shoulder, elbow, target: new THREE.Vector3(side * 0.3, 1.02, 0.36), pole: new THREE.Vector3(side, -0.6, -0.4) };
}

const _S = new THREE.Vector3(), _T = new THREE.Vector3(), _E = new THREE.Vector3(), _D = new THREE.Vector3(), _P = new THREE.Vector3();
function solveArm(arm, figure) {
  arm.shoulder.getWorldPosition(_S);
  _T.copy(arm.target).applyMatrix4(figure.matrixWorld);
  _P.copy(arm.pole).transformDirection(figure.matrixWorld);
  _D.subVectors(_T, _S);
  const d = THREE.MathUtils.clamp(_D.length(), Math.abs(UPPER - FORE) + 0.01, UPPER + FORE - 0.005);
  _D.normalize();
  const along = (UPPER * UPPER - FORE * FORE + d * d) / (2 * d);
  const out = Math.sqrt(Math.max(0, UPPER * UPPER - along * along));
  _P.addScaledVector(_D, -_P.dot(_D)).normalize();
  _E.copy(_S).addScaledVector(_D, along).addScaledVector(_P, out);
  _T.copy(_S).addScaledVector(_D, d);
  arm.shoulder.lookAt(_E);
  arm.shoulder.updateMatrixWorld(true);
  arm.elbow.lookAt(_T);
}

const _goal = new THREE.Vector3(), _pole = new THREE.Vector3(), _local = new THREE.Vector3();
function poseArms(s, t, dt) {
  const wiggle = REDUCED_MOTION ? 0 : 1;
  let tiltZ = 0, tiltX = 0, turnY = 0;
  for (const arm of s.arms) {
    const sd = arm.side;
    _goal.set(sd * 0.3, 1.02, 0.36); // hands resting in the lap
    _pole.set(sd, -0.6, -0.4);
    if (!s.alive) {
      _goal.set(sd * 0.4, 0.86, 0.08); // arms hanging
      _pole.set(sd, 0, -1);
    } else if (s.pose === "think" && sd === s.thinkSide) {
      if (s.thinkStyle === "scratch") {
        _goal.set(sd * 0.24, 1.9 + Math.sin(t * 14) * 0.025 * wiggle, -0.02 + Math.cos(t * 14) * 0.03 * wiggle);
        _pole.set(sd, 0.25, -0.3);
        tiltZ = -sd * 0.16; tiltX = -0.12;
      } else {
        _goal.set(sd * 0.05 + Math.sin(t * 3) * 0.025 * wiggle, 1.48 + Math.cos(t * 3) * 0.015 * wiggle, 0.34);
        _pole.set(sd, -1, 0.1);
        tiltZ = sd * 0.1; tiltX = 0.12;
      }
    } else if (s.pose === "point" && sd === s.pointSide && s.pointAt) {
      // reach almost straight toward the accused player's head
      _local.copy(s.pointAt.headWorld);
      _local.y += 0.25;
      s.figure.worldToLocal(_local);
      _local.sub(arm.shoulder.position).normalize();
      const jab = 0.5 + Math.max(0, Math.sin(t * 6)) * 0.07 * wiggle; // small accusing jabs
      _goal.copy(arm.shoulder.position).addScaledVector(_local, jab);
      _pole.set(sd, -1, 0);
      turnY = THREE.MathUtils.clamp(Math.atan2(_local.x, _local.z), -0.7, 0.7);
    } else if (s.pose === "talk" && sd === s.talkSide) {
      _goal.set(sd * 0.3 + Math.sin(t * 5) * 0.06 * wiggle, 1.24 + Math.sin(t * 7) * 0.06 * wiggle, 0.44);
      _pole.set(sd, -1, 0);
    }
    const k = Math.min(1, dt * 7);
    arm.target.lerp(_goal, k);
    arm.pole.lerp(_pole, k);
    solveArm(arm, s.figure);
  }
  const k = Math.min(1, dt * 5);
  s.headGroup.rotation.z += (tiltZ - s.headGroup.rotation.z) * k;
  s.headGroup.rotation.x += (tiltX - s.headGroup.rotation.x) * k;
  s.headGroup.rotation.y += (turnY - s.headGroup.rotation.y) * k;
}

function setPose(s, pose, seconds) {
  s.pose = pose;
  s.poseUntil = seconds ? performance.now() + seconds * 1000 : Infinity;
}
function startThinking(s) {
  if (s.pose === "think") return;
  s.thinkStyle = Math.random() < 0.5 ? "scratch" : "chin";
  s.thinkSide = Math.random() < 0.5 ? 1 : -1;
  setPose(s, "think");
}
function pointAt(s, target, seconds) {
  if (!target || target === s) return;
  s.pointAt = target;
  // use the arm on the target's side
  _local.copy(target.headWorld);
  s.figure.worldToLocal(_local);
  s.pointSide = _local.x >= 0 ? 1 : -1;
  setPose(s, "point", seconds);
}
// The player a message is mostly about: the one named most often (not the speaker).
function accusedIn(text, speaker) {
  const counts = new Map();
  for (const m of String(text).matchAll(/\bPlayer (\d+)\b/g)) {
    const id = `Player ${m[1]}`;
    if (id !== speaker && seats.has(id)) counts.set(id, (counts.get(id) || 0) + 1);
  }
  let best = null, n = 0;
  for (const [id, c] of counts) if (c > n) { best = id; n = c; }
  return best ? seats.get(best) : null;
}

// ---------------------------------------------------------------------------
// Seats
// ---------------------------------------------------------------------------
const seats = new Map(); // agent id ("Player 3") -> seat
const labels = $("labels");

function seatAngle(index, total) {
  // index 0 is the God at the far side; players fill the rest of the circle evenly.
  return -Math.PI / 2 + (index * Math.PI * 2) / total;
}

function makeLabel(name, color, cls) {
  const el = document.createElement("div");
  el.className = `seat ${cls || ""}`;
  el.innerHTML = `<div class="bubble"></div><div class="tag"><span class="dot" style="background:${color}"></span><span class="name"></span><span class="role" hidden></span><span class="note"></span></div>`;
  el.querySelector(".name").textContent = name;
  labels.appendChild(el);
  return { el, bubble: el.querySelector(".bubble"), note: el.querySelector(".note"), tag: el.querySelector(".tag"), roleChip: el.querySelector(".role") };
}

function addPlayer(name, index, total) {
  const color = PLAYER_COLORS[(index - 1) % PLAYER_COLORS.length];
  const angle = seatAngle(index, total);
  const group = new THREE.Group();
  group.position.set(Math.cos(angle) * 3.05, 0, Math.sin(angle) * 3.05);
  group.lookAt(0, 0, 0);

  const chairMat = new THREE.MeshStandardMaterial({ color: "#2c2433", roughness: 0.8 });
  const seatBox = new THREE.Mesh(new THREE.BoxGeometry(0.8, 0.1, 0.75), chairMat);
  seatBox.position.set(0, 0.62, 0);
  const back = new THREE.Mesh(new THREE.BoxGeometry(0.8, 1.0, 0.1), chairMat);
  back.position.set(0, 1.12, -0.36);
  for (const m of [seatBox, back]) { m.castShadow = true; group.add(m); }
  for (const [x, z] of [[-0.33, -0.3], [0.33, -0.3], [-0.33, 0.3], [0.33, 0.3]]) {
    const leg = new THREE.Mesh(new THREE.CylinderGeometry(0.04, 0.04, 0.6, 8), chairMat);
    leg.position.set(x, 0.3, z);
    group.add(leg);
  }

  const bodyMat = new THREE.MeshStandardMaterial({ color, roughness: 0.55 });
  const figure = new THREE.Group();
  const body = new THREE.Mesh(new THREE.CapsuleGeometry(0.3, 0.5, 6, 16), bodyMat);
  body.position.y = 1.08;
  const headGroup = new THREE.Group();
  headGroup.position.y = 1.72;
  const head = new THREE.Mesh(new THREE.SphereGeometry(0.26, 24, 18), bodyMat);
  head.castShadow = true;
  headGroup.add(head);
  const eyeMat = new THREE.MeshStandardMaterial({ color: "#10131c", roughness: 0.3 });
  for (const x of [-0.09, 0.09]) {
    const eye = new THREE.Mesh(new THREE.SphereGeometry(0.04, 12, 8), eyeMat);
    eye.position.set(x, 0.04, 0.23);
    headGroup.add(eye);
  }
  body.castShadow = true;
  const arms = [makeArm(1, bodyMat), makeArm(-1, bodyMat)];
  figure.add(body, headGroup, ...arms.map((a) => a.shoulder));
  group.add(figure);

  // ring on the floor that glows while the player speaks
  const ringMat = new THREE.MeshBasicMaterial({ color, transparent: true, opacity: 0 });
  const ring = new THREE.Mesh(new THREE.RingGeometry(0.55, 0.72, 48), ringMat);
  ring.rotation.x = -Math.PI / 2;
  ring.position.y = 0.03;
  group.add(ring);

  scene.add(group);
  const label = makeLabel(nameOf(name), color);
  const card = addCard(angle);
  const seat = {
    name, color, group, figure, bodyMat, ringMat, card, headGroup, arms, ...label,
    pose: "rest", poseUntil: 0, thinkStyle: "chin", thinkSide: 1, pointAt: null, pointSide: 1, talkSide: 1,
    headWorld: new THREE.Vector3(), alive: true, votes: 0, speakGlow: 0, bubbleTimer: null, bob: Math.random() * 6,
  };
  seats.set(name, seat);
  return seat;
}

function addGod(total) {
  const angle = seatAngle(0, total);
  const group = new THREE.Group();
  group.position.set(Math.cos(angle) * 3.3, 0, Math.sin(angle) * 3.3);
  group.lookAt(0, 0, 0);
  const figure = new THREE.Group();
  const robeMat = new THREE.MeshStandardMaterial({ color: "#efe4cf", roughness: 0.7, emissive: "#3a2a10", emissiveIntensity: 0.4 });
  const robe = new THREE.Mesh(new THREE.ConeGeometry(0.62, 1.7, 32, 1, true), robeMat);
  robe.position.y = 1.35;
  const headMat = new THREE.MeshStandardMaterial({ color: "#ffd38a", emissive: "#f2b45c", emissiveIntensity: 0.9 });
  const head = new THREE.Mesh(new THREE.SphereGeometry(0.3, 24, 18), headMat);
  head.position.y = 2.32;
  const halo = new THREE.Mesh(new THREE.TorusGeometry(0.36, 0.03, 12, 48), new THREE.MeshBasicMaterial({ color: "#ffd38a" }));
  halo.position.y = 2.74;
  halo.rotation.x = Math.PI / 2;
  const glow = new THREE.PointLight("#f2b45c", 6, 6, 1.5);
  glow.position.y = 2.4;
  figure.add(robe, head, halo, glow);
  group.add(figure);
  scene.add(group);
  const label = makeLabel("God", "#f2b45c", "god");
  label.note.textContent = "runs the game";
  const seat = { name: GOD, color: "#f2b45c", group, figure, headMat, glow, ...label, headWorld: new THREE.Vector3(), alive: true, speakGlow: 0, bob: 0, isGod: true };
  seats.set(GOD, seat);
  return seat;
}

function buildTable(nPlayers, gameId) {
  pickNames(nPlayers, gameId);
  const total = nPlayers + 1;
  addGod(total);
  for (let i = 0; i < nPlayers; i++) addPlayer(`Player ${i}`, i + 1, total);
}

// ---------------------------------------------------------------------------
// Overlays
// ---------------------------------------------------------------------------
const logList = $("log-list");
function logLine(seatName, html, cls) {
  const li = document.createElement("li");
  if (cls) li.className = cls;
  li.innerHTML = html;
  logList.appendChild(li);
  logList.scrollTop = logList.scrollHeight;
  return li;
}
function esc(s) { return String(s).replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]); }
function clock(ts) { return new Date(ts * 1000).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" }); }

function setPhase(title, sub) { $("phase").textContent = title; $("phase-sub").textContent = sub || ""; }

let captionTimer = null;
function announce(text, kill) {
  const cap = $("caption");
  $("caption-text").textContent = text;
  cap.classList.toggle("kill", !!kill);
  cap.classList.add("show");
  clearTimeout(captionTimer);
  captionTimer = setTimeout(() => cap.classList.remove("show"), 3800);
  const god = seats.get(GOD);
  if (god) god.speakGlow = 1;
}

function showBubble(seat, text) {
  for (const s of seats.values()) if (s !== seat && s.bubble.classList.contains("show")) s.bubble.classList.add("old");
  seat.bubble.className = "bubble show";
  seat.bubble.innerHTML = '<span class="txt"></span>';
  seat.bubble.firstChild.textContent = text;
  seat.el.style.zIndex = String(++zTop);
  clearTimeout(seat.bubbleTimer);
  const seconds = Math.min(16, 5 + text.length / 28);
  seat.bubbleTimer = setTimeout(() => seat.bubble.classList.remove("show"), seconds * 1000);
}
let zTop = 1;
function clearBubbles() {
  for (const s of seats.values()) { clearTimeout(s.bubbleTimer); s.bubble.classList.remove("show"); }
}

function showTyping(seat) {
  if (seat.bubble.classList.contains("show") && !seat.bubble.classList.contains("typing") && !seat.bubble.classList.contains("old")) return;
  seat.bubble.className = "bubble show typing";
  seat.bubble.innerHTML = "<i></i><i></i><i></i>";
  seat.el.style.zIndex = String(++zTop);
  clearTimeout(seat.bubbleTimer);
  seat.bubbleTimer = setTimeout(() => seat.bubble.classList.remove("show"), 30000);
}

// vote arcs
const voteArcs = [];
function drawVote(from, to) {
  const a = from.headWorld.clone();
  const b = to.headWorld.clone();
  const mid = a.clone().add(b).multiplyScalar(0.5);
  mid.y += 1.4;
  const curve = new THREE.QuadraticBezierCurve3(a, mid, b);
  const geo = new THREE.TubeGeometry(curve, 40, 0.025, 6, false);
  const mat = new THREE.MeshBasicMaterial({ color: from.color, transparent: true, opacity: 0.9 });
  const tube = new THREE.Mesh(geo, mat);
  const tip = new THREE.Mesh(new THREE.ConeGeometry(0.07, 0.18, 12), mat);
  tip.position.copy(b);
  tip.lookAt(curve.getPoint(0.94));
  tip.rotateX(-Math.PI / 2);
  scene.add(tube, tip);
  voteArcs.push(tube, tip);
}
function clearVotes() {
  for (const m of voteArcs) { scene.remove(m); m.geometry.dispose(); }
  voteArcs.length = 0;
  for (const s of seats.values()) {
    s.votes = 0;
    const chip = s.tag.querySelector(".votes");
    if (chip) chip.remove();
  }
}
function addVoteChip(seat) {
  seat.votes++;
  let chip = seat.tag.querySelector(".votes");
  if (!chip) { chip = document.createElement("span"); chip.className = "votes"; seat.tag.appendChild(chip); }
  chip.textContent = `${seat.votes} vote${seat.votes > 1 ? "s" : ""}`;
}

// ---------------------------------------------------------------------------
// Game state driven by events
// ---------------------------------------------------------------------------
const roles = {};
let gameEnded = false;
let showRoles = false;
try { showRoles = localStorage.getItem("mafia-show-roles") === "1"; } catch { /* storage blocked: default off */ }

// Cards flip face up and name tags show the role when "Show roles" is on, and always once the game is over.
function applyRoleVisibility() {
  const on = showRoles || gameEnded;
  for (const s of seats.values()) {
    if (s.isGod) continue;
    const known = Boolean(roles[s.name]);
    s.card.flipTarget = on && known ? 1 : 0;
    s.roleChip.hidden = !(on && known);
  }
  const toggle = $("roles-toggle");
  toggle.setAttribute("aria-checked", String(on));
  toggle.disabled = gameEnded;
}
$("roles-toggle").addEventListener("click", () => {
  showRoles = !showRoles;
  try { localStorage.setItem("mafia-show-roles", showRoles ? "1" : "0"); } catch { /* not saved */ }
  applyRoleVisibility();
});
let phase = "lobby";
let roundEndsAt = null;
let liveClock = false;
let speaker = null;

function eliminate(name, killed) {
  const s = seats.get(name);
  if (!s || !s.alive) return;
  s.alive = false;
  clearTimeout(s.bubbleTimer);
  s.bubble.classList.remove("show");
  s.el.classList.add("out");
  s.note.textContent = killed ? "killed at night" : "voted out";
  s.fade = 0;
  if (killed) flashRed(s);
}

let redLight = null;
function flashRed(seat) {
  redLight = new THREE.PointLight("#ff3b3b", 30, 5, 1.5);
  redLight.position.copy(seat.headWorld).add(new THREE.Vector3(0, 0.6, 0));
  redLight.userData.life = 1.6;
  scene.add(redLight);
}

function handle(e) {
  const seat = seats.get(e.sender);
  const isPrivate = !!e.to;
  lightLogTile(isPrivate ? "#5a4a8a" : (seat ? seat.color : "#888"));
  const data = e.data || {};

  switch (e.kind) {
    case "join":
      if (seat) seat.note.textContent = "";
      break;

    case "role_assigned": {
      roles[e.to] = data.role; // hidden unless "Show roles" is on, or the game is over
      const s = seats.get(e.to);
      if (s && getCardArt().faces[data.role]) {
        s.card.front.material.map = getCardArt().faces[data.role];
        s.card.front.material.color.set("#ffffff");
        s.card.front.material.needsUpdate = true;
        s.roleChip.textContent = data.role;
        s.roleChip.className = `role ${data.role.toLowerCase()}`;
      }
      applyRoleVisibility();
      break;
    }

    case "round_started": {
      clearVotes();
      clearBubbles();
      lightMixTarget = 0;
      const n = (e.text.match(/Round (\d+)/) || [])[1] || "";
      setPhase(`Round ${n} · Day`, "The agents discuss who the Mafia might be. Each one decides by itself when to speak.");
      logLine(GOD, `Round ${esc(n)} begins`, "game");
      const m = e.text.match(/\[(\d\d):(\d\d):(\d\d)\] Round .* end at (\d\d):(\d\d):(\d\d)/);
      if (m && liveClock) {
        const secs = ((+m[4] - +m[1]) * 3600 + (+m[5] - +m[2]) * 60 + (+m[6] - +m[3]) + 86400) % 86400;
        roundEndsAt = performance.now() + secs * 1000;
      }
      phase = "day";
      break;
    }

    case "round_ended":
      roundEndsAt = null;
      setPhase("Time's up", "Anyone still typing gets to finish.");
      break;

    case "typing":
      if (seat && seat.alive) { showTyping(seat); speaker = seat; startThinking(seat); }
      break;

    case "vote_request": {
      if (phase !== "vote") {
        phase = "vote";
        clearBubbles();
        setPhase("Voting", "Each agent votes to remove the player it suspects most.");
      }
      const voter = seats.get(e.to);
      if (voter) { voter.note.textContent = "voting…"; speaker = voter; }
      break;
    }

    case "kill_request":
      phase = "night";
      clearVotes();
      clearBubbles();
      lightMixTarget = 1;
      setPhase("Night", "Everyone sleeps. The Mafia secretly picks a victim.");
      announce("Night falls. The Mafia is choosing a victim…");
      break;

    case "kill":
      break; // private reply from the Mafia; the God announces the result

    case "message":
      if (e.sender === GOD) {
        const killed = /killed by the Mafia/.test(e.text);
        announce(rename(e.text), killed);
        logLine(GOD, esc(rename(e.text)), `game${killed ? " kill" : ""}`);
        if (data.eliminated) eliminate(data.eliminated, killed);
      } else if (seat && "vote" in data) {
        seat.note.textContent = "";
        const target = seats.get(`Player ${data.vote}`);
        if (target) { drawVote(seat, target); addVoteChip(target); }
        const targetName = nameOf(`Player ${data.vote}`);
        pointAt(seat, target, 3.5);
        showBubble(seat, `I vote for ${targetName}`);
        logLine(e.sender, `<span class="dot" style="background:${seat.color}"></span><div><b>${esc(nameOf(e.sender))}</b>votes for ${esc(targetName)}</div>`, "vote");
      } else if (seat) {
        showBubble(seat, rename(e.text));
        const accused = accusedIn(e.text, e.sender);
        if (accused) pointAt(seat, accused, 4.5);
        else { seat.talkSide = Math.random() < 0.5 ? 1 : -1; setPose(seat, "talk", 3.5); }
        speaker = seat;
        seat.speakGlow = 1;
        logLine(e.sender, `<span class="dot" style="background:${seat.color}"></span><div><b>${esc(nameOf(e.sender))}</b><span class="t">${clock(e.ts)}</span><p>${esc(rename(e.text))}</p></div>`);
      }
      break;

    case "game_over":
      gameOver(data.winner);
      break;
  }
}

function gameOver(winner) {
  phase = "over";
  roundEndsAt = null;
  lightMixTarget = 0;
  clearVotes();
  const mafiaId = Object.keys(roles).find((k) => roles[k] === "Mafia");
  const mafia = mafiaId ? nameOf(mafiaId) : null;
  gameEnded = true;
  applyRoleVisibility();
  for (const [name, role] of Object.entries(roles)) {
    const s = seats.get(name);
    if (!s) continue;
    s.note.textContent = role === "Mafia" ? "was the Mafia" : (s.alive ? "civilian" : s.note.textContent);
    if (role === "Mafia") { s.el.classList.add("mafia"); s.revealMafia = true; }
  }
  const title = winner === "Civilians" ? "The civilians win" : "The Mafia wins";
  setPhase(title, mafia ? `${mafia} was the Mafia.` : "");
  announce(mafia ? `${title}! ${mafia} was the Mafia.` : `${title}!`, winner !== "Civilians");
  logLine(GOD, esc(`${title}. ${mafia ? mafia + " was the Mafia." : ""}`), "game");
  setTimeout(() => showIntro(true), 12000);
}

// ---------------------------------------------------------------------------
// Render loop
// ---------------------------------------------------------------------------
const tmp = new THREE.Vector3();
const cDay = { sky: new THREE.Color(DAY.hemiSky), ground: new THREE.Color(DAY.hemiGround), lamp: new THREE.Color(DAY.lampColor) };
const cNight = { sky: new THREE.Color(NIGHT.hemiSky), ground: new THREE.Color(NIGHT.hemiGround), lamp: new THREE.Color(NIGHT.lampColor) };
const grey = new THREE.Color("#4a4f5c");
const red = new THREE.Color("#ff2a2a");
let last = performance.now();

function frame(now) {
  const dt = Math.min(0.05, (now - last) / 1000);
  last = now;
  const t = now / 1000;

  // day / night
  lightMix += (lightMixTarget - lightMix) * Math.min(1, dt * 1.5);
  hemi.color.copy(cDay.sky).lerp(cNight.sky, lightMix);
  hemi.groundColor.copy(cDay.ground).lerp(cNight.ground, lightMix);
  hemi.intensity = THREE.MathUtils.lerp(DAY.hemi, NIGHT.hemi, lightMix);
  lamp.color.copy(cDay.lamp).lerp(cNight.lamp, lightMix);
  lamp.intensity = THREE.MathUtils.lerp(DAY.lamp, NIGHT.lamp, lightMix);
  fill.intensity = THREE.MathUtils.lerp(DAY.fill, NIGHT.fill, lightMix);

  // log tiles fade
  for (const tile of logTiles) {
    tile.glow = Math.max(0, tile.glow - dt / 7);
    tile.mat.emissive.copy(tile.color).multiplyScalar(tile.glow * 1.6);
  }

  // figures
  for (const s of seats.values()) {
    s.speakGlow = Math.max(0, s.speakGlow - dt / 3);
    if (s.isGod) {
      s.figure.position.y = REDUCED_MOTION ? 0 : Math.sin(t * 1.2) * 0.08;
      s.glow.intensity = 6 + s.speakGlow * 14 + lightMix * 6;
      s.headMat.emissiveIntensity = 0.9 + s.speakGlow * 1.2;
    } else {
      if (!REDUCED_MOTION && s.alive) s.figure.position.y = Math.sin(t * 1.6 + s.bob) * 0.015 + s.speakGlow * Math.abs(Math.sin(t * 9)) * 0.05;
      s.ringMat.opacity = s.alive ? s.speakGlow * 0.85 : 0;
      if (!s.alive) {
        s.fade = Math.min(1, (s.fade || 0) + dt / 1.2);
        s.bodyMat.color.lerp(grey, s.fade * 0.08);
        s.figure.position.y = THREE.MathUtils.lerp(s.figure.position.y, -0.22, dt * 2);
      }
      if (s.revealMafia) {
        s.bodyMat.emissive.copy(red).multiplyScalar(0.35 + Math.sin(t * 3) * 0.15);
      }
    }
    if (s.arms) {
      if (s.pose !== "rest" && now > s.poseUntil) s.pose = "rest";
      s.group.updateMatrixWorld(true);
      poseArms(s, t, dt);
    }
    if (s.card) {
      s.card.flip += (s.card.flipTarget - s.card.flip) * Math.min(1, dt * (REDUCED_MOTION ? 30 : 4));
      s.card.group.rotation.x = s.card.flip * Math.PI;
      s.card.group.position.y = 1.13 + Math.sin(s.card.flip * Math.PI) * 0.28;
    }
    s.figure.getWorldPosition(tmp);
    s.headWorld.set(tmp.x, tmp.y + (s.isGod ? 2.32 : 1.72), tmp.z);
  }

  if (redLight) {
    redLight.userData.life -= dt;
    redLight.intensity = Math.max(0, redLight.userData.life) * 25;
    if (redLight.userData.life <= 0) { scene.remove(redLight); redLight = null; }
  }

  // camera: slow sway, drifting a little toward whoever is talking
  const sway = REDUCED_MOTION ? 0 : Math.sin(t * 0.07) * 0.16;
  const portrait = camera.aspect < 1;
  const dist = portrait ? 13.5 : 9.2;
  const height = portrait ? 10.5 : 6.0;
  camera.position.set(Math.sin(sway) * dist, height, Math.cos(sway) * dist);
  if (speaker && phase !== "over") focus.lerp(tmp.copy(speaker.headWorld).multiplyScalar(0.18).setY(lookTarget.y), Math.min(1, dt * 1.2));
  else focus.lerp(lookTarget, Math.min(1, dt));
  camera.lookAt(focus);

  renderer.render(scene, camera);

  // project name tags and bubbles above heads
  const w = innerWidth, h = innerHeight;
  for (const s of seats.values()) {
    tmp.copy(s.headWorld);
    tmp.y += s.isGod ? 0.62 : 0.42;
    tmp.project(camera);
    const x = (tmp.x * 0.5 + 0.5) * w;
    const y = (-tmp.y * 0.5 + 0.5) * h;
    // keep tags and bubbles on screen near the edges
    const half = s.el.offsetWidth / 2;
    const cx = Math.min(Math.max(x, half + 8), w - half - 8);
    s.el.style.transform = `translate(${cx}px, ${y}px) translate(-50%, -100%)`;
  }

  // round countdown (live games only)
  if (roundEndsAt) {
    const left = Math.max(0, Math.round((roundEndsAt - performance.now()) / 1000));
    $("timer").textContent = `${Math.floor(left / 60)}:${String(left % 60).padStart(2, "0")} left`;
  } else $("timer").textContent = "";

  requestAnimationFrame(frame);
}

function resize() {
  renderer.setSize(innerWidth, innerHeight);
  camera.aspect = innerWidth / innerHeight;
  camera.fov = camera.aspect < 1 ? 50 : 42;
  // The chat panel takes the right side on wide screens and the bottom on narrow ones:
  // centre the table in the space that's left.
  if (innerWidth > 820) camera.setViewOffset(innerWidth, innerHeight, 346 / 2, 0, innerWidth, innerHeight);
  else camera.setViewOffset(innerWidth, innerHeight, 0, innerHeight * 0.13, innerWidth, innerHeight);
  camera.updateProjectionMatrix();
}
addEventListener("resize", resize);
resize();
requestAnimationFrame(frame);

// ---------------------------------------------------------------------------
// Sources: live (viz/serve.py) or replay (assets/recording.json)
// ---------------------------------------------------------------------------
let mode = null;
let recording = null;
let live = null;

async function detect() {
  if (location.hash !== "#replay") {
    try {
      const r = await fetch("api/status", { cache: "no-store" });
      if (r.ok && (r.headers.get("content-type") || "").includes("json")) {
        live = await r.json();
        mode = "live";
        $("intro-text").textContent = `${live.players} AI agents sit at a table with the God, who runs the game. One of them is secretly the Mafia. Press play to start a real game and watch them argue, vote, and try to find out who it is.`;
        $("source").textContent = live.running ? "A game is already running. Press play to watch it." : "Live: pressing play starts a new game.";
        return;
      }
    } catch { /* no server: replay */ }
  }
  mode = "replay";
  try {
    recording = await (await fetch("assets/recording.json")).json();
    $("intro-text").textContent = `${recording.meta.players} AI agents sit at a table with the God, who runs the game. One of them is secretly the Mafia. Watch them argue, vote, and try to find out who it is.`;
    $("source").textContent = "Replay of a real game the agents played on 18 Nov 2026. Long silences are shortened.";
  } catch {
    $("error").textContent = "Couldn't load the game recording.";
    $("play").disabled = true;
  }
}

function resetTable() {
  for (const s of seats.values()) { scene.remove(s.group); if (s.card) scene.remove(s.card.group); s.el.remove(); }
  seats.clear();
  gameEnded = false;
  clearVotes();
  logList.innerHTML = "";
  for (const k of Object.keys(roles)) delete roles[k];
  for (const tile of logTiles) tile.glow = 0;
  logCursor = 0;
  lightMixTarget = 0;
  speaker = null;
  phase = "lobby";
  setPhase("", "");
}

function showIntro(again) {
  if (again) {
    $("play").setAttribute("aria-label", mode === "live" ? "Play another game" : "Watch again");
    $("source").textContent = mode === "live" ? "Press play to start another game." : "Press play to watch the replay again.";
  }
  $("intro").classList.remove("hide");
  $("log").classList.remove("show");
  $("legend").classList.remove("show");
  $("roles-toggle").classList.remove("show");
  $("play").disabled = false;
  $("play").focus();
}

function hideIntro() {
  $("intro").classList.add("hide");
  $("log").classList.add("show");
  $("legend").classList.add("show");
  $("roles-toggle").classList.add("show");
  applyRoleVisibility();
}

async function startLive() {
  $("play").disabled = true;
  $("error").textContent = "";
  let info;
  try {
    const r = await fetch("api/play", { method: "POST" });
    info = await r.json();
    if (!r.ok) throw new Error(info.error || "The game didn't start.");
  } catch (err) {
    $("error").textContent = err.message;
    $("play").disabled = false;
    return;
  }
  resetTable();
  buildTable(info.players, info.game);
  for (const s of seats.values()) if (!s.isGod) s.note.textContent = "starting…";
  liveClock = true;
  hideIntro();
  setPhase("Waiting for the agents", "Each agent is starting up as its own program.");
  const source = new EventSource(`api/events?game=${encodeURIComponent(info.game)}`);
  source.onmessage = (msg) => {
    const e = JSON.parse(msg.data);
    handle(e);
    if (e.kind === "game_over") source.close();
  };
}

function startReplay() {
  resetTable();
  buildTable(recording.meta.players, recording.meta.game_id);
  liveClock = false;
  hideIntro();
  setPhase("Taking seats", "");
  const events = recording.events;
  // Keep the real order, but shorten long silences so the replay runs a few minutes.
  // Hold the God's announcements and the night on screen long enough to read.
  let at = 1200;
  for (let i = 0; i < events.length; i++) {
    const prev = events[i - 1];
    const gap = prev ? events[i].ts - prev.ts : 0;
    let ms = Math.min(Math.max(gap, 0.4), 4.5) * 1000;
    if (["join", "role_assigned"].includes(events[i].kind)) ms = 250;
    else if (prev && prev.kind === "kill_request") ms = Math.max(ms, 3500);
    else if (prev && prev.kind === "message" && prev.sender === GOD) ms = Math.max(ms, 3200);
    at += ms;
    setTimeout(() => handle(events[i]), at);
  }
}

$("play").addEventListener("click", async () => {
  // card faces are drawn with the web fonts; give them a moment to arrive
  await Promise.race([document.fonts.ready, new Promise((r) => setTimeout(r, 1500))]);
  return mode === "live" ? startLive() : startReplay();
});
detect();
