/**
 * Campus Sentinel — Aplicação Web do Sistema Distribuído de Incidentes do Campus.
 *
 * Liga-se às APIs REST via Nginx Gateway (/api/users, /api/incidents, /api/notifications),
 * com autenticação JWT, Optimistic Concurrency Control (If-Match) e atualização em tempo real.
 */

const STATUS_LABELS = {
  OPEN: "Aberto",
  ASSIGNED: "Atribuído",
  IN_PROGRESS: "Em curso",
  RESOLVED: "Resolvido",
  CLOSED: "Encerrado",
};

const PRIO_LABELS = {
  LOW: "Baixa",
  MEDIUM: "Média",
  HIGH: "Alta",
  CRITICAL: "Urgente",
};

const ROLE_LABELS = {
  CAMPUS_USER: "Utilizador do Campus",
  TECHNICIAN: "Técnico",
  ADMIN: "Administrador",
};

const CATEGORY_LABELS = {
  EQUIPMENT: "Equipamento",
  ROOM_UNAVAILABLE: "Sala indisponível",
  CLEANING: "Limpeza",
  ELECTRICAL: "Elétrico",
  NETWORK: "Rede / Wi-Fi",
  ACCESS: "Acessos",
  OTHER: "Outro",
};

const state = {
  view: "overview",
  token: localStorage.getItem("cs_token") || null,
  user: JSON.parse(localStorage.getItem("cs_user") || "null"),
  readIds: new Set(JSON.parse(localStorage.getItem("cs_read_notifs") || "[]")),
  notifFilterMode: "all",
  techScope: "mine", // Para TECHNICIAN: "mine" | "open" | "all"
  usersById: {},
  technicians: [],
  incidents: [],
  notifications: [],
  stats: null,
  lastInstance: "—",
  lastCorrelationId: "—",
  activeIncidentId: null,
};

function currentRole() {
  return state.token && state.user ? state.user.role : null;
}

// ---------------------------------------------------------------------------
// Helpers gerais
// ---------------------------------------------------------------------------

function esc(val) {
  if (val === null || val === undefined) return "";
  return String(val)
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

function formatDateShort(iso) {
  if (!iso) return "—";
  try {
    const d = new Date(iso);
    return d.toLocaleDateString("pt-PT", {
      day: "2-digit",
      month: "2-digit",
      year: "numeric",
    });
  } catch {
    return iso;
  }
}

function formatDateTime(iso) {
  if (!iso) return "—";
  try {
    return new Date(iso).toLocaleString("pt-PT", {
      dateStyle: "short",
      timeStyle: "short",
    });
  } catch {
    return iso;
  }
}

function showToast(msg, type = "info") {
  const container = document.getElementById("toastContainer");
  const el = document.createElement("div");
  el.className = `toast ${type}`;
  el.textContent = msg;
  container.appendChild(el);
  setTimeout(() => el.remove(), 4200);
}

function saveReadIds() {
  localStorage.setItem("cs_read_notifs", JSON.stringify([...state.readIds]));
}

async function apiFetch(path, { method = "GET", body = null, headers = {}, auth = false } = {}) {
  const reqHeaders = { Accept: "application/json", ...headers };
  if (body !== null) reqHeaders["Content-Type"] = "application/json";
  if (auth && state.token) reqHeaders["Authorization"] = `Bearer ${state.token}`;

  const resp = await fetch(path, {
    method,
    headers: reqHeaders,
    body: body !== null ? JSON.stringify(body) : undefined,
  });

  const inst = resp.headers.get("X-Instance-Id");
  const cid = resp.headers.get("X-Correlation-ID");
  if (inst) state.lastInstance = inst;
  if (cid) state.lastCorrelationId = cid;
  updateDiagnosticsUI();

  const degradedBanner = document.getElementById("degradedBanner");
  if (resp.headers.get("X-Degraded-Mode") === "true") {
    degradedBanner.classList.remove("hidden");
  } else if (path.startsWith("/api/incidents") && method !== "GET") {
    degradedBanner.classList.add("hidden");
  }

  const text = await resp.text();
  let data = null;
  try {
    data = text ? JSON.parse(text) : null;
  } catch {
    data = text;
  }

  if (!resp.ok) {
    const code = data?.error?.code || `HTTP_${resp.status}`;
    const message =
      data?.error?.message || (typeof data === "string" ? data : `Erro HTTP ${resp.status}`);
    if (
      resp.status === 401 &&
      auth &&
      ["TOKEN_EXPIRED", "INVALID_TOKEN", "MISSING_AUTH_TOKEN"].includes(code)
    ) {
      state.token = null;
      state.user = null;
      localStorage.removeItem("cs_token");
      localStorage.removeItem("cs_user");
      applyRoleExperience();
    }
    const err = new Error(message);
    err.status = resp.status;
    err.code = code;
    throw err;
  }

  return { status: resp.status, headers: resp.headers, data };
}

function updateDiagnosticsUI() {
  const footerInfo = document.getElementById("footerInstanceInfo");
  if (footerInfo && state.lastInstance !== "—") {
    footerInfo.textContent = `Réplica: ${state.lastInstance}`;
  }
  const helpBox = document.getElementById("helpDiagBox");
  if (helpBox) {
    helpBox.textContent = `Instância: ${state.lastInstance} | Correlation-ID: ${state.lastCorrelationId}`;
  }
}

// ---------------------------------------------------------------------------
// Modais & Dropdown
// ---------------------------------------------------------------------------

function openModal(id) {
  document.getElementById(id).classList.remove("hidden");
}

function closeModal(id) {
  document.getElementById(id).classList.add("hidden");
}

function setAuthModalTab(tab) {
  const loginForm = document.getElementById("loginForm");
  const registerForm = document.getElementById("registerForm");
  const title = document.getElementById("authModalTitle");
  document.querySelectorAll(".modal-tab").forEach((b) => {
    b.classList.toggle("active", b.dataset.authTab === tab);
  });
  if (tab === "register") {
    loginForm.classList.add("hidden");
    registerForm.classList.remove("hidden");
    title.textContent = "Criar utilizador";
  } else {
    registerForm.classList.add("hidden");
    loginForm.classList.remove("hidden");
    title.textContent = "Iniciar sessão";
  }
}

// ---------------------------------------------------------------------------
// Sessão & Autenticação JWT
// ---------------------------------------------------------------------------

function saveSession(token, user) {
  state.token = token;
  state.user = user;
  localStorage.setItem("cs_token", token);
  localStorage.setItem("cs_user", JSON.stringify(user));
  applyRoleExperience();
}

function logout() {
  state.token = null;
  state.user = null;
  localStorage.removeItem("cs_token");
  localStorage.removeItem("cs_user");
  applyRoleExperience();
  switchView("overview");
  showToast("Sessão terminada.", "info");
}

/**
 * Adapta menus, textos, painéis e ações da interface consoante o papel autenticado:
 * - CAMPUS_USER: reportar e acompanhar os seus incidentes (somente leitura na gestão)
 * - TECHNICIAN:  fila de intervenções atribuídas / por assumir, sem gestão de utilizadores
 * - ADMIN:       gestão global do campus, utilizadores, despacho e monitorização distribuída
 * - Visitante:   vista resumida com convite a iniciar sessão
 */
function applyRoleExperience() {
  renderUserMenu();
  const role = currentRole();

  const authGate = document.getElementById("authGate");
  const appShell = document.getElementById("appShell");
  const topBellBtn = document.getElementById("topBellBtn");
  const isAuthed = Boolean(role);
  if (authGate && appShell) {
    authGate.classList.toggle("hidden", isAuthed);
    appShell.classList.toggle("hidden", !isAuthed);
  }
  if (topBellBtn) {
    topBellBtn.classList.toggle("hidden", !isAuthed);
  }

  const topbarContext = document.getElementById("topbarContext");
  const guestBanner = document.getElementById("guestBanner");
  const navUsersBtn = document.getElementById("navUsersBtn");
  const navIncidentsLabel = document.getElementById("navIncidentsLabel");
  const overviewTitle = document.getElementById("overviewTitle");
  const overviewSubtitle = document.getElementById("overviewSubtitle");
  const overviewNewBtn = document.getElementById("overviewNewIncidentBtn");
  const incidentsTitle = document.getElementById("incidentsTitle");
  const incidentsSubtitle = document.getElementById("incidentsSubtitle");
  const incidentsNewBtn = document.getElementById("incidentsNewBtn");
  const techScopeTabs = document.getElementById("techScopeTabs");
  const infraPanel = document.getElementById("overviewInfraPanel");
  const roleGuidePanel = document.getElementById("overviewRoleGuidePanel");
  const roleGuideTitle = document.getElementById("roleGuideTitle");
  const roleGuideBody = document.getElementById("roleGuideBody");

  guestBanner.classList.toggle("hidden", Boolean(role));
  navUsersBtn.classList.toggle("hidden", role !== "ADMIN");
  techScopeTabs.classList.toggle("hidden", role !== "TECHNICIAN");
  infraPanel.classList.toggle("hidden", role !== "ADMIN");
  roleGuidePanel.classList.toggle("hidden", role === "ADMIN");

  // Se um utilizador sem permissão estava em Utilizadores, volta para Visão geral
  if (state.view === "users" && role !== "ADMIN") {
    switchView("overview");
  }

  if (role === "CAMPUS_USER") {
    topbarContext.textContent = "Portal do Utilizador";
    navIncidentsLabel.textContent = "Os meus incidentes";
    overviewTitle.textContent = "O meu resumo";
    overviewSubtitle.textContent = "Acompanhamento dos incidentes reportados no campus.";
    overviewNewBtn.textContent = "Reportar incidente";
    overviewNewBtn.classList.remove("hidden");
    incidentsTitle.textContent = "Os meus incidentes";
    incidentsSubtitle.textContent = "Registo e estado das ocorrências que submeteu.";
    incidentsNewBtn.textContent = "Reportar incidente";
    incidentsNewBtn.classList.remove("hidden");
    document.getElementById("kpiLabel1").textContent = "Reportados por mim";
    document.getElementById("kpiLabel2").textContent = "Em tratamento";
    document.getElementById("kpiLabel3").textContent = "Resolvidos / encerrados";
    document.getElementById("kpiLabel4").textContent = "Atualizações";
    document.getElementById("overviewRecentTitle").textContent = "Os meus incidentes";
    roleGuideTitle.textContent = "Atualizações recentes";
  } else if (role === "TECHNICIAN") {
    topbarContext.textContent = "Equipa de Manutenção";
    navIncidentsLabel.textContent = "Intervenções";
    overviewTitle.textContent = "Painel de manutenção";
    overviewSubtitle.textContent = "Fila de intervenções atribuídas e ocorrências por assumir.";
    overviewNewBtn.textContent = "Registar ocorrência";
    overviewNewBtn.classList.remove("hidden");
    incidentsTitle.textContent = "Intervenções de manutenção";
    incidentsSubtitle.textContent = "Gestão técnica de atribuições, progresso e encerramento.";
    incidentsNewBtn.textContent = "Registar ocorrência";
    incidentsNewBtn.classList.remove("hidden");
    document.getElementById("kpiLabel1").textContent = "Atribuídos a mim";
    document.getElementById("kpiLabel2").textContent = "Por atribuir no campus";
    document.getElementById("kpiLabel3").textContent = "Concluídos por mim";
    document.getElementById("kpiLabel4").textContent = "Notificações";
    document.getElementById("overviewRecentTitle").textContent = "A minha fila de intervenções";
    roleGuideTitle.textContent = "Incidentes por atribuir";
  } else if (role === "ADMIN") {
    topbarContext.textContent = "Administração do Campus";
    navIncidentsLabel.textContent = "Incidentes";
    overviewTitle.textContent = "Visão geral";
    overviewSubtitle.textContent = "Coordenação global de incidentes, despacho de técnicos e estado dos serviços.";
    overviewNewBtn.textContent = "Novo incidente";
    overviewNewBtn.classList.remove("hidden");
    incidentsTitle.textContent = "Gestão de incidentes";
    incidentsSubtitle.textContent = "Despacho de ocorrências, acompanhamento e encerramento.";
    incidentsNewBtn.textContent = "Novo incidente";
    incidentsNewBtn.classList.remove("hidden");
    document.getElementById("kpiLabel1").textContent = "Total de incidentes";
    document.getElementById("kpiLabel2").textContent = "Em aberto / em curso";
    document.getElementById("kpiLabel3").textContent = "Resolvidos / encerrados";
    document.getElementById("kpiLabel4").textContent = "Notificações processadas";
    document.getElementById("overviewRecentTitle").textContent = "Incidentes recentes";
  } else {
    topbarContext.textContent = "Gestão do Campus";
    navIncidentsLabel.textContent = "Incidentes";
    overviewTitle.textContent = "Visão geral";
    overviewSubtitle.textContent = "Estado atual das ocorrências de manutenção do campus.";
    overviewNewBtn.classList.add("hidden");
    incidentsTitle.textContent = "Incidentes do campus";
    incidentsSubtitle.textContent = "Consulta de ocorrências registadas no campus.";
    incidentsNewBtn.classList.add("hidden");
    document.getElementById("kpiLabel1").textContent = "Total de incidentes";
    document.getElementById("kpiLabel2").textContent = "Em aberto / em curso";
    document.getElementById("kpiLabel3").textContent = "Resolvidos / encerrados";
    document.getElementById("kpiLabel4").textContent = "Notificações";
    document.getElementById("overviewRecentTitle").textContent = "Incidentes recentes";
    roleGuideTitle.textContent = "Notificações recentes";
  }
}

function renderUserMenu() {
  const nameEl = document.getElementById("topUserName");
  const ddIn = document.getElementById("dropdownLoggedIn");
  const ddOut = document.getElementById("dropdownLoggedOut");

  if (state.token && state.user) {
    nameEl.textContent = state.user.name;
    document.getElementById("ddUserName").textContent = state.user.name;
    document.getElementById("ddUserEmail").textContent = state.user.email;
    document.getElementById("ddUserRole").textContent =
      ROLE_LABELS[state.user.role] || state.user.role;
    ddIn.classList.remove("hidden");
    ddOut.classList.add("hidden");
  } else {
    nameEl.textContent = "Iniciar sessão";
    ddIn.classList.add("hidden");
    ddOut.classList.remove("hidden");
  }
}

async function handleLoginSubmit(e) {
  e.preventDefault();
  const email = document.getElementById("loginEmail").value.trim();
  const password = document.getElementById("loginPassword").value;
  try {
    const { data } = await apiFetch("/api/users/login", {
      method: "POST",
      body: { email, password },
    });
    saveSession(data.access_token, data.user);
    document.getElementById("loginPassword").value = "";
    closeModal("authModal");
    showToast(`Sessão iniciada como ${data.user.name}.`, "success");
    await refreshAllData();
  } catch (err) {
    showToast(err.message, "error");
  }
}

async function handleRegisterSubmit(e) {
  e.preventDefault();
  const name = document.getElementById("regName").value.trim();
  const email = document.getElementById("regEmail").value.trim();
  const password = document.getElementById("regPassword").value;
  const department = document.getElementById("regDept").value.trim() || null;

  try {
    await apiFetch("/api/users", {
      method: "POST",
      body: { name, email, password, role: "CAMPUS_USER", department },
    });
    const { data: auth } = await apiFetch("/api/users/login", {
      method: "POST",
      body: { email, password },
    });
    saveSession(auth.access_token, auth.user);
    e.target.reset();
    closeModal("authModal");
    showToast(`Conta criada e sessão iniciada como ${auth.user.name}.`, "success");
    await refreshAllData();
  } catch (err) {
    showToast(err.message, "error");
  }
}

async function handleAdminCreateUserSubmit(e) {
  e.preventDefault();
  if (currentRole() !== "ADMIN") {
    showToast("Apenas administradores podem criar utilizadores por este painel.", "error");
    return;
  }
  const name = document.getElementById("admRegName").value.trim();
  const email = document.getElementById("admRegEmail").value.trim();
  const password = document.getElementById("admRegPassword").value;
  const role = document.getElementById("admRegRole").value;
  const department = document.getElementById("admRegDept").value.trim() || null;

  try {
    const { data } = await apiFetch("/api/users", {
      method: "POST",
      auth: true,
      body: { name, email, password, role, department },
    });
    e.target.reset();
    closeModal("adminCreateUserModal");
    showToast(
      `Utilizador ${data.name} (${ROLE_LABELS[data.role] || data.role}) criado com sucesso.`,
      "success"
    );
    await loadUsers();
  } catch (err) {
    showToast(err.message, "error");
  }
}

// ---------------------------------------------------------------------------
// Navegação entre vistas
// ---------------------------------------------------------------------------

function switchView(viewName) {
  state.view = viewName;
  document.querySelectorAll(".nav-item").forEach((btn) => {
    btn.classList.toggle("active", btn.dataset.view === viewName);
  });
  document.querySelectorAll(".view").forEach((sec) => {
    sec.classList.toggle("active", sec.id === `view-${viewName}`);
  });

  if (viewName === "overview") renderOverview();
  if (viewName === "incidents") loadIncidents();
  if (viewName === "notifications") loadNotifications();
  if (viewName === "users") loadUsers();
}

// ---------------------------------------------------------------------------
// Dados: Health, Utilizadores, Incidentes, Notificações
// ---------------------------------------------------------------------------

async function loadHealth() {
  const services = [
    ["users", "/api/users/health/ready"],
    ["incidents", "/api/incidents/health/ready"],
    ["notifications", "/api/notifications/health/ready"],
  ];

  await Promise.all(
    services.map(async ([svc, url]) => {
      const row = document.querySelector(`.health-row[data-svc="${svc}"] .status-pill`);
      if (!row) return;
      row.classList.remove("up", "degraded", "down");
      try {
        const resp = await fetch(url);
        const data = await resp.json().catch(() => ({}));
        if (resp.ok && data.status === "degraded") {
          row.classList.add("degraded");
          row.textContent = "Degradado (Outbox)";
        } else if (resp.ok) {
          row.classList.add("up");
          row.textContent = "Operacional";
        } else {
          row.classList.add("down");
          row.textContent = `Indisponível (${resp.status})`;
        }
      } catch {
        row.classList.add("down");
        row.textContent = "Sem resposta";
      }
    })
  );
}

async function loadUsers() {
  if (!state.token) return;
  const role = currentRole();
  try {
    if (role !== "ADMIN") {
      // GET /api/users é exclusivo de ADMIN; outros perfis consultam apenas o próprio perfil (/me)
      const { data: me } = await apiFetch("/api/users/me", { auth: true });
      state.usersById = { [me.id]: me };
      state.technicians = me.role === "TECHNICIAN" ? [me] : [];
      return;
    }

    const { data } = await apiFetch("/api/users?limit=200&offset=0", { auth: true });
    state.usersById = {};
    state.technicians = [];
    for (const u of data.items) {
      state.usersById[u.id] = u;
      if (u.role === "TECHNICIAN") state.technicians.push(u);
    }

    const filterRole = document.getElementById("usersRoleFilter").value;
    const filtered = filterRole
      ? data.items.filter((u) => u.role === filterRole)
      : data.items;

    document.getElementById("usersCountLabel").textContent = `${filtered.length} utilizador(es)`;
    const tbody = document.getElementById("usersTableBody");
    if (!filtered.length) {
      tbody.innerHTML = `<tr><td colspan="5" class="empty-state">Nenhum utilizador encontrado.</td></tr>`;
      return;
    }

    tbody.innerHTML = filtered
      .map(
        (u) => `
        <tr>
          <td><strong>${esc(u.name)}</strong></td>
          <td>${esc(u.email)}</td>
          <td><span class="role-label">${esc(ROLE_LABELS[u.role] || u.role)}</span></td>
          <td>${esc(u.department || "—")}</td>
          <td style="text-align:right">
            <button type="button" class="btn btn-subtle" onclick="openLoginWithEmail('${esc(u.email)}')">Entrar</button>
          </td>
        </tr>`
      )
      .join("");
  } catch (err) {
    showToast(`Erro ao carregar utilizadores: ${err.message}`, "error");
  }
}

window.openLoginWithEmail = function openLoginWithEmail(email) {
  setAuthModalTab("login");
  document.getElementById("loginEmail").value = email;
  document.getElementById("loginPassword").value = "";
  openModal("authModal");
  setTimeout(() => document.getElementById("loginPassword").focus(), 50);
};

async function loadIncidents() {
  if (!state.token) return;
  const role = currentRole();
  const params = new URLSearchParams({ limit: "100", offset: "0" });
  const st = document.getElementById("filterStatus").value;
  const pr = document.getElementById("filterPriority").value;
  const cat = document.getElementById("filterCategory").value;
  if (st) params.set("status", st);
  if (pr) params.set("priority", pr);
  if (cat) params.set("category", cat);

  // Escopo automático por perfil (no servidor, CAMPUS_USER já é filtrado automaticamente)
  if (role === "TECHNICIAN" && state.user) {
    if (state.techScope === "mine") {
      params.set("assigned_technician_id", state.user.id);
    } else if (state.techScope === "open" && !st) {
      params.set("status", "OPEN");
    }
  }

  try {
    const [filteredRes, globalRes] = await Promise.all([
      apiFetch(`/api/incidents?${params.toString()}`, { auth: true }),
      apiFetch("/api/incidents?limit=100&offset=0", { auth: true }),
    ]);
    state.incidents = globalRes.data.items;
    const data = filteredRes.data;

    document.getElementById("incidentsCountLabel").textContent = `${data.total} incidente(s)`;
    const tbody = document.getElementById("incidentsTableBody");
    if (!data.items.length) {
      const emptyMsg =
        role === "CAMPUS_USER"
          ? "Ainda não reportou nenhum incidente. Clique em 'Reportar incidente' para criar o primeiro."
          : role === "TECHNICIAN" && state.techScope === "mine"
          ? "Não tem incidentes atribuídos neste momento. Veja a aba 'Por atribuir' para assumir uma intervenção."
          : "Nenhum incidente encontrado.";
      tbody.innerHTML = `<tr><td colspan="7" class="empty-state">${emptyMsg}</td></tr>`;
      return;
    }

    const actionLabel =
      role === "ADMIN" ? "Gerir" : role === "TECHNICIAN" ? "Intervir" : "Detalhes";

    tbody.innerHTML = data.items
      .map((inc) => {
        const tech = inc.assigned_technician_id
          ? state.usersById[inc.assigned_technician_id]
          : null;
        const quickClaim =
          role === "TECHNICIAN" && inc.status === "OPEN"
            ? `<button type="button" class="btn btn-primary" style="margin-right:6px" onclick="claimIncident('${inc.id}', ${inc.version})">Assumir</button>`
            : "";
        return `
          <tr>
            <td>
              <div style="font-weight:600">${esc(inc.title)}</div>
              <div class="muted small">${esc(CATEGORY_LABELS[inc.category] || inc.category)} · ${formatDateShort(inc.created_at)}</div>
            </td>
            <td>${esc(inc.location)}</td>
            <td><span class="tag tag-prio-${esc(inc.priority)}">${esc(PRIO_LABELS[inc.priority] || inc.priority)}</span></td>
            <td><span class="tag tag-status-${esc(inc.status)}">${esc(STATUS_LABELS[inc.status] || inc.status)}</span></td>
            <td>${esc(tech ? tech.name : inc.assigned_technician_id ? inc.assigned_technician_id.slice(0, 8) : "Por atribuir")}</td>
            <td><span class="version-pill">v${inc.version}</span></td>
            <td style="text-align:right;white-space:nowrap;">
              ${quickClaim}<button type="button" class="btn btn-subtle" onclick="openIncidentDetail('${inc.id}')">${actionLabel}</button>
            </td>
          </tr>`;
      })
      .join("");
  } catch (err) {
    showToast(`Erro ao carregar incidentes: ${err.message}`, "error");
  }
}

window.claimIncident = async function claimIncident(incidentId, version) {
  if (!state.user || state.user.role !== "TECHNICIAN") return;
  try {
    await apiFetch(`/api/incidents/${incidentId}/assign`, {
      method: "POST",
      auth: true,
      headers: { "If-Match": `"${version}"` },
      body: { technician_id: state.user.id },
    });
    showToast("Incidente assumido na sua fila de intervenções.", "success");
    await refreshAllData();
  } catch (err) {
    showToast(err.message, "error");
    if (err.status === 409) await loadIncidents();
  }
};

function buildNotifSummary(n) {
  const payloadData = n.payload?.data || {};
  const title = payloadData.title || `Incidente ${String(n.incident_id).slice(0, 8)}`;
  const dateStr = formatDateShort(n.occurred_at || n.processed_at);

  let subtitle = n.message;
  if (n.event_type === "incident.created") {
    const p = PRIO_LABELS[payloadData.priority] || payloadData.priority || "";
    subtitle = `Novo incidente com prioridade ${p}.`;
  } else if (n.event_type === "incident.assigned") {
    const tech = state.usersById[payloadData.assigned_technician_id];
    subtitle = `Atribuído ao técnico ${tech ? tech.name : "de manutenção"}.`;
  } else if (n.event_type === "incident.status_updated") {
    const st = STATUS_LABELS[payloadData.status] || payloadData.status || "";
    subtitle = `Estado alterado para ${st}.`;
  } else if (n.event_type === "incident.closed") {
    subtitle = payloadData.resolution_notes
      ? `Incidente encerrado. ${payloadData.resolution_notes}`
      : "Incidente encerrado.";
  }

  return { title, subtitle, dateStr };
}

function updateUnreadBadges() {
  const unreadCount = state.notifications.filter((n) => !state.readIds.has(n.id)).length;
  const topDot = document.getElementById("topBellDot");
  const sideDot = document.getElementById("sidebarNotifDot");
  topDot.classList.toggle("hidden", unreadCount === 0);
  sideDot.classList.toggle("has-unread", unreadCount > 0);
}

async function loadNotifications() {
  if (!state.token) return;
  try {
    const role = currentRole();
    const evType = document.getElementById("notifTypeFilter").value;
    const params = new URLSearchParams({ limit: "60", offset: "0" });
    if (evType) params.set("event_type", evType);

    const listPromise = apiFetch(`/api/notifications?${params.toString()}`, { auth: true });
    const statsPromise =
      role === "ADMIN" || role === "TECHNICIAN"
        ? apiFetch("/api/notifications/stats", { auth: true })
        : Promise.resolve({ data: null });

    const [{ data: listData }, { data: statsData }] = await Promise.all([
      listPromise,
      statsPromise,
    ]);

    state.stats = statsData;
    if (!evType) state.notifications = listData.items;
    updateUnreadBadges();
    renderNotificationsList(listData.items);
    if (state.view === "overview") renderOverview();
  } catch (err) {
    showToast(`Erro ao carregar notificações: ${err.message}`, "error");
  }
}

function renderNotificationsList(items) {
  const box = document.getElementById("notificationsBox");
  const role = currentRole();
  let scopedItems = items;
  if (role === "CAMPUS_USER" && state.user) {
    const myIncidentIds = new Set(
      state.incidents.filter((i) => i.reporter_id === state.user.id).map((i) => i.id)
    );
    scopedItems = items.filter((n) => myIncidentIds.has(n.incident_id));
  }
  const visible =
    state.notifFilterMode === "unread"
      ? scopedItems.filter((n) => !state.readIds.has(n.id))
      : scopedItems;

  if (!visible.length) {
    box.innerHTML = `<div class="empty-state">Sem notificações para apresentar.</div>`;
    return;
  }

  box.innerHTML = visible
    .map((n) => {
      const isRead = state.readIds.has(n.id);
      const { title, subtitle, dateStr } = buildNotifSummary(n);
      return `
        <div class="notif-row ${isRead ? "read" : ""}" onclick="handleNotifClick('${n.id}', '${n.incident_id}')">
          <div class="notif-icon-box" aria-hidden="true">
            <svg width="15" height="15" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.35">
              <path d="M12 6a4 4 0 0 0-8 0c0 4-1.5 5.5-1.5 5.5h11S12 10 12 6z"/>
              <path d="M6.8 13.2a1.4 1.4 0 0 0 2.4 0"/>
            </svg>
          </div>
          <div class="notif-body">
            <div class="notif-title">${esc(title)}</div>
            <div class="notif-desc">${esc(subtitle)} · ${dateStr}</div>
          </div>
          <div class="notif-meta-right" title="Versão OCC e instância consumidora">
            v${n.incident_version} · ${esc(n.processed_by_instance)}
          </div>
        </div>`;
    })
    .join("");
}

window.handleNotifClick = function handleNotifClick(notifId, incidentId) {
  state.readIds.add(notifId);
  saveReadIds();
  updateUnreadBadges();
  renderNotificationsList(state.notifications);
  openIncidentDetail(incidentId);
};

function renderOverview() {
  const role = currentRole();
  let scoped = state.incidents;
  let kpi1 = 0;
  let kpi2 = 0;
  let kpi3 = 0;
  let kpi4 = state.stats ? state.stats.total_notifications : state.notifications.length;

  if (role === "CAMPUS_USER" && state.user) {
    scoped = state.incidents.filter((i) => i.reporter_id === state.user.id);
    kpi1 = scoped.length;
    kpi2 = scoped.filter((i) => ["OPEN", "ASSIGNED", "IN_PROGRESS"].includes(i.status)).length;
    kpi3 = scoped.filter((i) => ["RESOLVED", "CLOSED"].includes(i.status)).length;
    const myIds = new Set(scoped.map((i) => i.id));
    kpi4 = state.notifications.filter((n) => myIds.has(n.incident_id)).length;
  } else if (role === "TECHNICIAN" && state.user) {
    const mine = state.incidents.filter((i) => i.assigned_technician_id === state.user.id);
    const openCampus = state.incidents.filter((i) => i.status === "OPEN");
    scoped = mine.length ? mine : openCampus;
    kpi1 = mine.filter((i) => i.status !== "CLOSED").length;
    kpi2 = openCampus.length;
    kpi3 = mine.filter((i) => ["RESOLVED", "CLOSED"].includes(i.status)).length;
  } else {
    kpi1 = state.incidents.length;
    kpi2 = state.incidents.filter((i) => ["OPEN", "ASSIGNED", "IN_PROGRESS"].includes(i.status)).length;
    kpi3 = state.incidents.filter((i) => ["RESOLVED", "CLOSED"].includes(i.status)).length;
  }

  document.getElementById("kpiTotal").textContent = kpi1;
  document.getElementById("kpiActive").textContent = kpi2;
  document.getElementById("kpiClosed").textContent = kpi3;
  document.getElementById("kpiNotifs").textContent = kpi4;

  const recentBox = document.getElementById("overviewRecentList");
  const recent = scoped.slice(0, 6);
  if (!recent.length) {
    const emptyText =
      role === "CAMPUS_USER"
        ? "Ainda não reportou nenhum incidente."
        : role === "TECHNICIAN"
        ? "Sem intervenções pendentes na sua fila."
        : "Ainda não existem incidentes registados.";
    recentBox.innerHTML = `<div class="empty-state">${emptyText}</div>`;
  } else {
    recentBox.innerHTML = recent
      .map(
        (inc) => `
        <div class="simple-list-row" onclick="openIncidentDetail('${inc.id}')">
          <div>
            <div style="font-weight:600">${esc(inc.title)}</div>
            <div class="muted small">${esc(inc.location)} · ${formatDateShort(inc.created_at)}</div>
          </div>
          <div style="display:flex;gap:12px;align-items:center;">
            <span class="tag tag-prio-${esc(inc.priority)}">${esc(PRIO_LABELS[inc.priority] || inc.priority)}</span>
            <span class="tag tag-status-${esc(inc.status)}">${esc(STATUS_LABELS[inc.status] || inc.status)}</span>
          </div>
        </div>`
      )
      .join("");
  }

  if (role === "ADMIN") {
    const barsEl = document.getElementById("overviewConsumersBars");
    const byInst = state.stats?.by_instance || {};
    const entries = Object.entries(byInst).sort((a, b) => a[0].localeCompare(b[0]));
    const totalNotifs = Math.max(1, state.stats?.total_notifications || 1);
    if (!entries.length) {
      barsEl.innerHTML = `<span class="muted small">Sem eventos consumidos ainda.</span>`;
    } else {
      barsEl.innerHTML = entries
        .map(([inst, count]) => {
          const pct = Math.round((count / totalNotifs) * 100);
          return `
            <div class="bar-row">
              <span class="mono">${esc(inst)}</span>
              <div class="bar-track"><div class="bar-fill" style="width:${pct}%"></div></div>
              <strong style="text-align:right">${count}</strong>
            </div>`;
        })
        .join("");
    }
  } else {
    // Painel secundário operacional real (sem textos genéricos)
    const secBody = document.getElementById("roleGuideBody");
    const secAction = document.getElementById("roleSecondaryActionBtn");
    if (role === "TECHNICIAN") {
      secAction.textContent = "Ver por atribuir";
      secAction.onclick = () => {
        state.techScope = "open";
        document.querySelectorAll("#techScopeTabs .seg-btn").forEach((b) =>
          b.classList.toggle("active", b.dataset.tscope === "open")
        );
        switchView("incidents");
      };
      const openList = state.incidents.filter((i) => i.status === "OPEN").slice(0, 5);
      secBody.innerHTML = openList.length
        ? openList
            .map(
              (inc) => `
              <div class="simple-list-row" onclick="openIncidentDetail('${inc.id}')">
                <div>
                  <div style="font-weight:500">${esc(inc.title)}</div>
                  <div class="muted small">${esc(inc.location)}</div>
                </div>
                <button type="button" class="btn btn-subtle" onclick="event.stopPropagation(); claimIncident('${inc.id}', ${inc.version})">Assumir</button>
              </div>`
            )
            .join("")
        : `<div class="empty-state">Sem incidentes abertos por atribuir.</div>`;
    } else {
      secAction.textContent = "Ver todas";
      secAction.onclick = () => switchView("notifications");
      let notifs = state.notifications;
      if (role === "CAMPUS_USER" && state.user) {
        const myIds = new Set(
          state.incidents.filter((i) => i.reporter_id === state.user.id).map((i) => i.id)
        );
        notifs = notifs.filter((n) => myIds.has(n.incident_id));
      }
      const latestNotifs = notifs.slice(0, 5);
      secBody.innerHTML = latestNotifs.length
        ? latestNotifs
            .map((n) => {
              const { title, subtitle, dateStr } = buildNotifSummary(n);
              return `
                <div class="simple-list-row" onclick="handleNotifClick('${n.id}', '${n.incident_id}')">
                  <div>
                    <div style="font-weight:500">${esc(title)}</div>
                    <div class="muted small">${esc(subtitle)} · ${dateStr}</div>
                  </div>
                </div>`;
            })
            .join("")
        : `<div class="empty-state">Sem atualizações recentes.</div>`;
    }
  }
}

// ---------------------------------------------------------------------------
// Criar Incidente & Modal de Detalhe / Gestão (com OCC If-Match)
// ---------------------------------------------------------------------------

function requestNewIncidentModal() {
  if (!state.token) {
    setAuthModalTab("login");
    openModal("authModal");
    showToast("Inicie sessão para registar um incidente.", "info");
    return;
  }
  openModal("newIncidentModal");
}

async function handleCreateIncident(e) {
  e.preventDefault();
  try {
    const { data } = await apiFetch("/api/incidents", {
      method: "POST",
      auth: true,
      body: {
        title: document.getElementById("incTitle").value.trim(),
        category: document.getElementById("incCategory").value,
        priority: document.getElementById("incPriority").value,
        location: document.getElementById("incLocation").value.trim(),
        description: document.getElementById("incDescription").value.trim(),
      },
    });
    e.target.reset();
    closeModal("newIncidentModal");
    showToast(`Incidente "${data.title}" registado (v${data.version}).`, "success");
    await refreshAllData();
    setTimeout(loadNotifications, 800);
  } catch (err) {
    showToast(err.message, "error");
  }
}

window.openIncidentDetail = async function openIncidentDetail(incidentId) {
  state.activeIncidentId = incidentId;
  openModal("incidentDetailModal");
  const bodyEl = document.getElementById("incidentDetailBody");
  bodyEl.innerHTML = `<div class="empty-state">A carregar detalhes...</div>`;

  try {
    const [{ data: inc }, { data: notifData }] = await Promise.all([
      apiFetch(`/api/incidents/${incidentId}`, { auth: true }),
      apiFetch(`/api/notifications?incident_id=${incidentId}&limit=50`, { auth: true }),
    ]);

    document.getElementById("detailTitle").textContent = inc.title;
    document.getElementById("detailSubtitle").textContent = `ID: ${inc.id} · ETag/Versão: v${inc.version}`;

    const reporter = state.usersById[inc.reporter_id];
    const tech = inc.assigned_technician_id
      ? state.usersById[inc.assigned_technician_id]
      : null;

    const canManage =
      state.user && (state.user.role === "ADMIN" || state.user.role === "TECHNICIAN");
    const isAdmin = state.user && state.user.role === "ADMIN";

    let actionsSection = "";
    if (inc.status === "CLOSED") {
      actionsSection = `<div class="muted small">Este incidente encontra-se <strong>Encerrado</strong> e não admite novas alterações.</div>`;
    } else if (!state.token) {
      actionsSection = `
        <div class="action-row">
          <span class="muted small">Inicie sessão como Técnico ou Administrador para gerir este incidente.</span>
          <button type="button" class="btn btn-primary" onclick="closeModal('incidentDetailModal'); openModal('authModal');">Iniciar sessão</button>
        </div>`;
    } else if (!canManage) {
      // Para CAMPUS_USER nem sequer mostramos controlos de gestão — apenas resumo informativo
      actionsSection = "";
    } else {
      const techOpts = state.technicians
        .map(
          (t) =>
            `<option value="${t.id}" ${inc.assigned_technician_id === t.id ? "selected" : ""}>${esc(t.name)} (${esc(t.email)})</option>`
        )
        .join("");

      let assignHtml = "";
      if (isAdmin) {
        assignHtml = state.technicians.length
          ? `<div class="action-row">
               <select id="detailTechSelect" style="flex:1">${techOpts}</select>
               <button type="button" class="btn btn-subtle" onclick="doAssignIncident('${inc.id}', ${inc.version})">Atribuir técnico</button>
             </div>`
          : `<div class="muted small">Crie um utilizador com papel Técnico para poder atribuir.</div>`;
      } else if (state.user.role === "TECHNICIAN" && inc.assigned_technician_id !== state.user.id) {
        assignHtml = `<div class="action-row">
          <button type="button" class="btn btn-primary" onclick="claimIncident('${inc.id}', ${inc.version}).then(() => openIncidentDetail('${inc.id}'))">Assumir este incidente</button>
        </div>`;
      }

      const statusBtns = [];
      if (inc.status === "ASSIGNED" || inc.status === "RESOLVED") {
        statusBtns.push(
          `<button type="button" class="btn btn-primary" onclick="doUpdateStatus('${inc.id}', 'IN_PROGRESS', ${inc.version})">Passar para Em curso</button>`
        );
      }
      if (inc.status === "ASSIGNED" || inc.status === "IN_PROGRESS") {
        statusBtns.push(
          `<button type="button" class="btn btn-primary" onclick="doUpdateStatus('${inc.id}', 'RESOLVED', ${inc.version})">Marcar Resolvido</button>`
        );
      }
      if (inc.status !== "OPEN" || isAdmin) {
        statusBtns.push(
          `<button type="button" class="btn btn-danger" onclick="doCloseIncident('${inc.id}', ${inc.version})">Encerrar incidente</button>`
        );
      }

      actionsSection = `
        <div class="detail-actions-box">
          <div class="muted small" style="font-weight:600;">${isAdmin ? "Despacho e gestão" : "Ações técnicas"} (versão v${inc.version})</div>
          ${assignHtml}
          <label style="font-size:12.5px;font-weight:600;color:#374151;display:flex;flex-direction:column;gap:4px;">
            Notas de intervenção / resolução (opcional)
            <input type="text" id="detailNotesInput" placeholder="Ex.: Cabo substituído e equipamento validado." value="${esc(inc.resolution_notes || "")}" />
          </label>
          <div class="action-row">${statusBtns.join("")}</div>
        </div>`;
    }

    const actionsBlockHtml =
      actionsSection && !actionsSection.includes("detail-actions-box")
        ? `<div class="detail-actions-box">${actionsSection}</div>`
        : actionsSection;

    const timelineHtml = notifData.items.length
      ? notifData.items
          .map(
            (n) => `
            <div class="timeline-item">
              <div style="display:flex;justify-content:space-between;gap:8px;">
                <strong>v${n.incident_version} · ${esc(n.event_type)}</strong>
                <span class="muted mono">${esc(n.processed_by_instance)} · ${formatDateTime(n.processed_at)}</span>
              </div>
              <div class="muted" style="margin-top:2px">${esc(n.message)}</div>
            </div>`
          )
          .join("")
      : `<div class="timeline-item muted">Ainda sem eventos processados para este incidente.</div>`;

    bodyEl.innerHTML = `
      <div class="detail-grid">
        <div><span class="muted">Estado:</span> <span class="tag tag-status-${esc(inc.status)}">${esc(STATUS_LABELS[inc.status] || inc.status)}</span></div>
        <div><span class="muted">Prioridade:</span> <span class="tag tag-prio-${esc(inc.priority)}">${esc(PRIO_LABELS[inc.priority] || inc.priority)}</span></div>
        <div><span class="muted">Categoria:</span> ${esc(CATEGORY_LABELS[inc.category] || inc.category)}</div>
        <div><span class="muted">Localização:</span> ${esc(inc.location)}</div>
        <div><span class="muted">Reportado por:</span> ${esc(reporter ? reporter.name : inc.reporter_id)}</div>
        <div><span class="muted">Técnico:</span> ${esc(tech ? tech.name : "Por atribuir")}</div>
      </div>

      <div>
        <div class="muted small" style="margin-bottom:4px;font-weight:600;">Descrição</div>
        <div>${esc(inc.description)}</div>
      </div>

      ${actionsBlockHtml}

      <div>
        <div class="muted small" style="margin-bottom:6px;font-weight:600;">Histórico de notificações assíncronas</div>
        <div class="timeline-list">${timelineHtml}</div>
      </div>`;
  } catch (err) {
    bodyEl.innerHTML = `<div class="empty-state">${esc(err.message)}</div>`;
  }
};

window.doAssignIncident = async function doAssignIncident(incidentId, version) {
  const techId = document.getElementById("detailTechSelect").value;
  try {
    await apiFetch(`/api/incidents/${incidentId}/assign`, {
      method: "POST",
      auth: true,
      headers: { "If-Match": `"${version}"` },
      body: { technician_id: techId },
    });
    showToast("Incidente atribuído com sucesso.", "success");
    await refreshAllData();
    setTimeout(() => openIncidentDetail(incidentId), 450);
  } catch (err) {
    showToast(err.message, "error");
    if (err.status === 409) openIncidentDetail(incidentId);
  }
};

window.doUpdateStatus = async function doUpdateStatus(incidentId, targetStatus, version) {
  const notes = document.getElementById("detailNotesInput")?.value.trim() || null;
  try {
    await apiFetch(`/api/incidents/${incidentId}/status`, {
      method: "PATCH",
      auth: true,
      headers: { "If-Match": `"${version}"` },
      body: { status: targetStatus, notes },
    });
    showToast(`Estado alterado para ${STATUS_LABELS[targetStatus] || targetStatus}.`, "success");
    await refreshAllData();
    setTimeout(() => openIncidentDetail(incidentId), 450);
  } catch (err) {
    showToast(err.message, "error");
    if (err.status === 409) openIncidentDetail(incidentId);
  }
};

window.doCloseIncident = async function doCloseIncident(incidentId, version) {
  const notes = document.getElementById("detailNotesInput")?.value.trim() || null;
  try {
    await apiFetch(`/api/incidents/${incidentId}/close`, {
      method: "POST",
      auth: true,
      headers: { "If-Match": `"${version}"` },
      body: { resolution_notes: notes },
    });
    showToast("Incidente encerrado com sucesso.", "success");
    await refreshAllData();
    setTimeout(() => openIncidentDetail(incidentId), 450);
  } catch (err) {
    showToast(err.message, "error");
    if (err.status === 409) openIncidentDetail(incidentId);
  }
};

async function refreshAllData() {
  if (!state.token) return;
  await loadUsers();
  await Promise.all([loadIncidents(), loadNotifications(), loadHealth()]);
  renderOverview();
}

// ---------------------------------------------------------------------------
// Inicialização e Eventos DOM
// ---------------------------------------------------------------------------

function applyTheme(theme) {
  const isDark = theme === "dark";
  document.documentElement.setAttribute("data-theme", isDark ? "dark" : "light");
  localStorage.setItem("cs_theme", isDark ? "dark" : "light");
  const moon = document.getElementById("themeIconMoon");
  const sun = document.getElementById("themeIconSun");
  if (moon && sun) {
    moon.classList.toggle("hidden", isDark);
    sun.classList.toggle("hidden", !isDark);
  }
}

document.addEventListener("DOMContentLoaded", async () => {
  // Inicializa tema guardado (ou preferência do sistema)
  const savedTheme = localStorage.getItem("cs_theme");
  const initialTheme =
    savedTheme ||
    (window.matchMedia && window.matchMedia("(prefers-color-scheme: dark)").matches
      ? "dark"
      : "light");
  applyTheme(initialTheme);

  document.getElementById("themeToggleBtn").addEventListener("click", () => {
    const current = document.documentElement.getAttribute("data-theme");
    applyTheme(current === "dark" ? "light" : "dark");
  });

  applyRoleExperience();

  // Botões do ecrã de autenticação inicial e banner
  document.getElementById("gateLoginBtn").addEventListener("click", () => {
    setAuthModalTab("login");
    openModal("authModal");
  });
  document.getElementById("gateRegisterBtn").addEventListener("click", () => {
    setAuthModalTab("register");
    openModal("authModal");
  });
  document.getElementById("guestLoginBtn").addEventListener("click", () => {
    setAuthModalTab("login");
    openModal("authModal");
  });
  document.getElementById("guestRegisterBtn").addEventListener("click", () => {
    setAuthModalTab("register");
    openModal("authModal");
  });

  // Escopo de técnico (Atribuídos a mim / Por atribuir / Todos)
  document.querySelectorAll("#techScopeTabs .seg-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      state.techScope = btn.dataset.tscope;
      document.querySelectorAll("#techScopeTabs .seg-btn").forEach((b) =>
        b.classList.toggle("active", b === btn)
      );
      loadIncidents();
    });
  });

  // Navegação sidebar
  document.querySelectorAll(".nav-item").forEach((btn) => {
    btn.addEventListener("click", () => switchView(btn.dataset.view));
  });
  document.querySelectorAll("[data-goto]").forEach((btn) => {
    btn.addEventListener("click", () => switchView(btn.dataset.goto));
  });
  document.getElementById("brandLink").addEventListener("click", (e) => {
    e.preventDefault();
    switchView("overview");
  });
  document.getElementById("topBellBtn").addEventListener("click", () => {
    switchView("notifications");
  });

  // Dropdown do utilizador
  const dropdown = document.getElementById("userDropdown");
  document.getElementById("userTriggerBtn").addEventListener("click", (e) => {
    e.stopPropagation();
    dropdown.classList.toggle("hidden");
  });
  document.addEventListener("click", () => dropdown.classList.add("hidden"));

  document.getElementById("ddOpenLoginBtn").addEventListener("click", () => {
    setAuthModalTab("login");
    openModal("authModal");
  });
  document.getElementById("ddOpenRegisterBtn").addEventListener("click", () => {
    setAuthModalTab("register");
    openModal("authModal");
  });
  document.getElementById("ddSwitchAccountBtn").addEventListener("click", () => {
    setAuthModalTab("login");
    openModal("authModal");
  });
  document.getElementById("ddLogoutBtn").addEventListener("click", logout);

  // Fechar modais
  document.querySelectorAll("[data-close-modal]").forEach((btn) => {
    btn.addEventListener("click", () => closeModal(btn.dataset.closeModal));
  });
  document.querySelectorAll(".modal-backdrop").forEach((bd) => {
    bd.addEventListener("click", (e) => {
      if (e.target === bd) bd.classList.add("hidden");
    });
  });

  // Abas do modal de autenticação
  document.querySelectorAll(".modal-tab").forEach((btn) => {
    btn.addEventListener("click", () => setAuthModalTab(btn.dataset.authTab));
  });

  // Forms
  document.getElementById("loginForm").addEventListener("submit", handleLoginSubmit);
  document.getElementById("registerForm").addEventListener("submit", handleRegisterSubmit);
  document.getElementById("adminCreateUserForm").addEventListener("submit", handleAdminCreateUserSubmit);
  document.getElementById("createIncidentForm").addEventListener("submit", handleCreateIncident);

  // Botões de ação
  document.getElementById("overviewNewIncidentBtn").addEventListener("click", requestNewIncidentModal);
  document.getElementById("incidentsNewBtn").addEventListener("click", requestNewIncidentModal);
  document.getElementById("usersNewBtn").addEventListener("click", () => {
    openModal("adminCreateUserModal");
  });
  document.getElementById("overviewRefreshHealthBtn").addEventListener("click", async () => {
    await Promise.all([loadHealth(), loadNotifications()]);
    renderOverview();
  });

  // Filtros
  ["filterStatus", "filterPriority", "filterCategory"].forEach((id) => {
    document.getElementById(id).addEventListener("change", loadIncidents);
  });
  document.getElementById("refreshIncidentsBtn").addEventListener("click", loadIncidents);

  document.getElementById("usersRoleFilter").addEventListener("change", loadUsers);
  document.getElementById("refreshUsersBtn").addEventListener("click", loadUsers);

  // Notificações: Marcar tudo como lido + abas Todas/Não lidas + filtro tipo
  document.getElementById("markAllReadBtn").addEventListener("click", () => {
    state.notifications.forEach((n) => state.readIds.add(n.id));
    saveReadIds();
    updateUnreadBadges();
    renderNotificationsList(state.notifications);
    showToast("Todas as notificações foram marcadas como lidas.", "info");
  });
  document.querySelectorAll(".seg-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      state.notifFilterMode = btn.dataset.nfilter;
      document.querySelectorAll(".seg-btn").forEach((b) =>
        b.classList.toggle("active", b === btn)
      );
      loadNotifications();
    });
  });
  document.getElementById("notifTypeFilter").addEventListener("change", loadNotifications);
  document.getElementById("refreshNotifBtn").addEventListener("click", loadNotifications);

  // Ajuda e suporte
  document.getElementById("sidebarHelpBtn").addEventListener("click", () => openModal("helpModal"));

  // Carga inicial (arranca na vista Visão geral)
  switchView("overview");
  await refreshAllData();

  // Polling suave de 5s para notificações e saúde dos serviços (apenas quando autenticado)
  setInterval(async () => {
    if (!state.token) return;
    await loadHealth();
    if (state.view === "notifications" || state.view === "overview") {
      await loadNotifications();
    }
  }, 5000);
});
