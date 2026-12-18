"use strict";

const $ = (id) => document.getElementById(id);
const connectionDialog = $("connection-dialog");
const hostsInput = $("hosts");
const historySelect = $("connection-history");
const createDialog = $("create-dialog");
const importDialog = $("import-dialog");
const exportDialog = $("export-dialog");
const deleteDialog = $("delete-dialog");
const editor = $("editor");
const encodingInput = $("node-encoding");
const valueInput = $("node-value");
const navigation = $("navigation");
const entries = new Map();
const dateFormat = new Intl.DateTimeFormat("zh-CN", {
  dateStyle: "medium",
  timeStyle: "medium",
});

const messages = {
  invalid_hosts: "请输入有效的 ZooKeeper 地址，例如 127.0.0.1:2181。",
  invalid_credentials: "Digest 认证需要同时填写用户名和密码，用户名不能包含冒号。",
  chroot_missing: "指定的 ZooKeeper 根路径不存在。",
  connection_changed: "服务器连接已切换，请重新选取节点。",
  connection_unavailable: "ZooKeeper 暂时不可用，请检查连接。",
  node_missing: "节点已不存在。",
  node_exists: "父节点下已有同名节点。",
  node_not_empty: "节点仍有子节点，请重新读取节点后再试。",
  delete_path_too_large: "节点路径过长，超出 ZooKeeper 单个事务的大小上限。",
  ephemeral_parent: "临时节点不能创建子节点。",
  version_conflict: "节点数据已被修改，请重新读取节点后再试。",
  permission_denied: "当前 ZooKeeper 身份无权执行此操作。",
  authentication_failed: "ZooKeeper 认证失败。",
  protected_path: "此节点受到保护，无法执行该操作。",
  invalid_name: "请输入单层节点名，名称不能包含 /。",
  invalid_path: "节点路径不符合 ZooKeeper 格式。",
  invalid_search_regex: "正则表达式无效，请检查输入。",
  invalid_data: "数据格式无效，请检查所选编码和内容。",
  invalid_text: "当前数据无法按所选编码显示为文本。",
  invalid_version: "节点版本无效，请重新读取节点。",
  data_too_large: "数据过大，最多支持 1 MiB。",
  timeout: "ZooKeeper 请求超时，请稍后重试。",
  write_unconfirmed: "未收到写入结果，请重新读取节点确认服务器状态。",
  invalid_import: "目录结构无效，请重新选择目录。",
  import_path_conflict: "目录和文件不能占用同一个节点路径。",
  import_file_has_children: "这个文件对应的节点已有子节点，不能作为文件叶节点导入。",
  import_request_too_large: "本次上传超过 8 MiB 请求上限，请缩小所选目录。",
  import_file_too_large: "该文件与对应路径超过 ZooKeeper 单个请求的大小上限。",
  import_file_incomplete: "本地文件未能完整读取，请重新选择目录。",
  import_too_many_nodes: "一个目录最多导入 4096 个节点。",
  import_no_files: "所选目录没有可读取的文件。",
  import_directory_unreadable: "无法读取所选目录，请检查访问权限。",
  import_invalid_zip: "ZIP 无效或已损坏，请重新选择文件。",
  import_zip_unsupported: "ZIP 包含加密条目、符号链接或不支持的压缩格式。",
  import_zip_expanded_too_large: "ZIP 解压后的文件总大小超过 32 MiB。",
  export_invalid_name: "节点名无法用作本地文件或目录名。",
  export_name_conflict: "同一目录下的节点名称在本地文件系统中可能冲突。",
  export_tree_changed: "下载期间节点结构发生变化，请重新下载。",
  export_incomplete: "下载中断，请重试。",
  network_error: "无法访问本地 Web 服务。",
};

let connection = { id: null, state: "disconnected" };
let recentHosts = [];
let hostsEdited = false;
let connectionBusy = false;
let statusRequest = 0;
let selectedPath = null;
let detailRequest = 0;
let node = null;
let encodingNode = null;
let editingEncoding = "utf8";
let originalValue = "";
let draftValue = "";
let lineEndingSource = "";
let mutationBusy = false;
let directoryImport = null;
let exportTarget = null;
let deleteTarget = null;
let searchState = null;
let notificationTimer;

function icon(name) {
  const element = document.createElement("i");
  element.className = `icon icon-${name}`;
  element.setAttribute("aria-hidden", "true");
  return element;
}

function messageFor(error) {
  return messages[error.message] ?? "操作失败，请检查 ZooKeeper 服务后重试。";
}

function apiError(data) {
  if (data.error === "connection_changed") void pollStatus();
  const error = new Error(data.error);
  error.details = data;
  return error;
}

async function apiResponse(route, {
  method = "GET", parameters, body, accept = "application/json", connectionId = connection.id, signal,
  contentType = "application/json",
} = {}) {
  const query = parameters ? `?${new URLSearchParams(parameters)}` : "";
  const headers = { Accept: accept };
  if (connectionId) headers["X-ZK-Connection"] = connectionId;
  if (method !== "GET") headers["Content-Type"] = contentType;
  const requestBody = contentType === "application/json" ? JSON.stringify(body ?? {}) : body;
  let response;
  try {
    response = await fetch(`/api/${route}${query}`, {
      method,
      headers,
      body: method === "GET" ? undefined : requestBody,
      signal,
      cache: "no-store",
    });
  } catch (error) {
    if (signal?.aborted) throw error;
    const localRequest = method === "GET" || route === "connection" || route === "node/encoding"
      || (route === "import/zip" && parameters?.preview === "1");
    throw new Error(localRequest ? "network_error" : "write_unconfirmed");
  }
  if (!response.ok) throw apiError(await response.json());
  return response;
}

async function api(route, options) {
  const response = await apiResponse(route, options);
  return response.json();
}

function setMessage(element, message) {
  element.textContent = message;
  element.hidden = !message;
}

function notify(message, error = false) {
  const element = $("notification");
  clearTimeout(notificationTimer);
  element.dataset.error = error;
  setMessage(element, message);
  notificationTimer = setTimeout(() => setMessage(element, ""), error ? 6500 : 3000);
}

function connected() {
  return connection.state === "connected";
}

function dirty() {
  return node !== null && originalValue !== draftValue;
}

function allowDiscard() {
  return !dirty() || window.confirm("放弃未保存的节点数据修改？");
}

function updateControls() {
  const canRead = connected() && !connectionBusy && !mutationBusy;
  const canEdit = canRead && node !== null && !node.protected;
  const converting = node !== null && encodingNode === node;
  $("open-connection").disabled = connectionBusy || mutationBusy;
  $("refresh-tree").disabled = !canRead;
  $("refresh-node").disabled = !canRead;
  $("retry-detail").disabled = !canRead;
  $("locate-node").disabled = !canRead;
  $("query").disabled = !canRead;
  $("leaves").disabled = !canRead;
  $("regex").disabled = !canRead;
  $("search-leaf-hint").hidden = $("leaves").checked;
  $("submit-search").disabled = !canRead || !($("query").value.trim() || $("leaves").checked);
  $("open-create").disabled = !canEdit || node.ephemeral;
  $("open-export").disabled = !canRead || node === null;
  $("export-start").disabled = !canRead || exportTarget?.connectionId !== connection.id || !!exportTarget?.controller;
  const deleteButton = $("open-delete");
  deleteButton.disabled = !canEdit || node.path === "/";
  deleteButton.title = node?.num_children ? "删除子树" : "删除节点";
  deleteButton.setAttribute("aria-label", deleteButton.title);
  valueInput.readOnly = !canEdit || converting;
  encodingInput.disabled = !canRead || converting;
  $("save-node").disabled = !canEdit || converting || !dirty();
  $("reset-node").disabled = !canEdit || converting || !dirty();
  if (importDialog) {
    $("open-import").disabled = !canEdit || node.ephemeral;
    $("import-submit").disabled = !canRead || !directoryImport?.source || !importDialog.open
      || importDialog.dataset.busy === "true" || !$("import-parent").value.startsWith("/");
  }
}

function showEmpty(title, iconName, message = "", retry = false) {
  node = null;
  $("node-detail").hidden = true;
  $("empty-icon").replaceChildren(icon(iconName));
  $("empty-heading").textContent = title;
  setMessage($("empty-message"), message);
  $("retry-detail").hidden = !retry;
  $("empty-detail").hidden = false;
  updateControls();
}

function prefillHosts() {
  const hosts = connection.hosts ?? recentHosts[0] ?? hostsInput.defaultValue;
  if (hostsInput.value !== hosts) hostsInput.value = hosts;
}

function applyConnection(next) {
  const changed = next.id !== connection.id;
  const wasConnected = connected();
  connection = next;
  const state = $("connection-status");
  state.dataset.state = connection.state;
  state.textContent = { connected: "已连接", reconnecting: "重连中", disconnected: "未连接" }[connection.state];
  setMessage($("connection-hosts"), connection.hosts ?? "");
  $("connection-hosts").title = connection.hosts ?? "";
  $("connection-caption").textContent = connection.id ? "连接设置" : "连接服务器";
  if (next.history && (next.history.length !== recentHosts.length
      || next.history.some((hosts, index) => hosts !== recentHosts[index]))) {
    recentHosts = next.history;
    historySelect.replaceChildren(new Option("最近连接", ""), ...recentHosts.map((hosts) => new Option(hosts, hosts)));
    historySelect.hidden = recentHosts.length === 0;
  }
  $("recent-connection-host").textContent = recentHosts[0] ?? "";
  $("recent-connection").hidden = Boolean(connection.id) || !recentHosts.length;
  if (!hostsEdited) prefillHosts();
  if (changed) {
    if (dirty()) notify("连接已切换，当前编辑已结束。", true);
    for (const dialog of [createDialog, importDialog, deleteDialog]) if (dialog?.open) dialog.close();
    entries.clear();
    detailRequest += 1;
    selectedPath = null;
    clearSearch();
    showEmpty(connection.id ? "等待连接" : "尚未连接", "plug");
  }
  if (connected() && !selectedPath) {
    const root = treeEntry({ name: "/", path: "/" });
    root.open = true;
    void loadChildren(root);
    void selectNode("/");
  } else if (connected() && !wasConnected) {
    for (const entry of entries.values()) {
      if (entry.open && entry.children === null) void loadChildren(entry);
    }
    if (node === null && selectedPath) void selectNode(selectedPath);
  }
  updateControls();
}

async function pollStatus() {
  if (connectionBusy) return;
  const request = ++statusRequest;
  try {
    const next = await api("connection");
    if (request === statusRequest) applyConnection(next);
  } catch {
    if (request === statusRequest && connection.id) applyConnection({ ...connection, state: "reconnecting" });
  }
}

function treeEntry(item) {
  if (!entries.has(item.path)) {
    entries.set(item.path, { ...item, open: false, children: null, error: "", loading: false, request: 0 });
  }
  return entries.get(item.path);
}

async function loadChildren(entry) {
  const request = ++entry.request;
  entry.loading = true;
  entry.error = "";
  renderNavigation();
  try {
    const { children } = await api("children", { parameters: { path: entry.path } });
    if (request !== entry.request || entries.get(entry.path) !== entry) return;
    entry.children = children.map(treeEntry);
  } catch (error) {
    if (request !== entry.request || entries.get(entry.path) !== entry) return;
    entry.error = messageFor(error);
  } finally {
    if (request === entry.request && entries.get(entry.path) === entry) {
      entry.loading = false;
      renderNavigation();
    }
  }
}

function treeMessage(text) {
  const item = document.createElement("li");
  item.className = "tree-message";
  item.textContent = text;
  return item;
}

function list() {
  const element = document.createElement("ul");
  element.className = "navigation-list";
  return element;
}

function treeItem(entry) {
  const item = document.createElement("li");
  const row = document.createElement("div");
  row.className = "tree-row";
  row.classList.toggle("selected", entry.path === selectedPath);
  const leaf = (entry.children?.length ?? (node?.path === entry.path ? node.num_children : null)) === 0;
  if (leaf && entry.path !== "/") {
    const spacer = document.createElement("span");
    spacer.className = "tree-spacer";
    row.append(spacer);
  } else {
    const toggle = document.createElement("button");
    toggle.type = "button";
    toggle.className = "icon-button";
    toggle.title = entry.open ? "折叠子节点" : "展开子节点";
    toggle.setAttribute("aria-label", `${toggle.title} ${entry.path}`);
    toggle.setAttribute("aria-expanded", entry.open);
    toggle.dataset.action = "toggle";
    toggle.dataset.path = entry.path;
    toggle.append(icon(entry.open ? "chevron-down" : "chevron-right"));
    row.append(toggle);
  }
  const button = document.createElement("button");
  const label = document.createElement("span");
  label.className = "tree-label";
  label.textContent = entry.path === "/" ? "/  根节点" : entry.name;
  button.type = "button";
  button.className = "tree-select";
  button.title = entry.path;
  button.dataset.action = "select";
  button.dataset.path = entry.path;
  if (entry.path === selectedPath) button.setAttribute("aria-current", "true");
  button.append(icon(leaf && entry.path !== "/" ? "file" : entry.open ? "folder-open" : "folder"), label);
  row.append(button);
  item.append(row);
  if (entry.open && (entry.loading || entry.error || entry.children?.length)) {
    const children = list();
    if (entry.loading) children.append(treeMessage("正在加载…"));
    if (entry.error) children.append(treeMessage(entry.error));
    for (const child of entry.children ?? []) children.append(treeItem(child));
    item.append(children);
  }
  return item;
}

function searchItem(result) {
  const item = document.createElement("li");
  const entry = treeEntry(result);
  const row = document.createElement("div");
  const button = document.createElement("button");
  const content = document.createElement("span");
  const name = document.createElement("span");
  const path = document.createElement("span");
  row.className = "tree-row";
  if (result.leaf === false) {
    const toggle = document.createElement("button");
    toggle.type = "button";
    toggle.className = "icon-button";
    toggle.title = entry.open ? "折叠子节点" : "展开子节点";
    toggle.setAttribute("aria-label", `${toggle.title} ${result.path}`);
    toggle.setAttribute("aria-expanded", entry.open);
    toggle.dataset.action = "toggle";
    toggle.dataset.path = result.path;
    toggle.append(icon(entry.open ? "chevron-down" : "chevron-right"));
    row.append(toggle);
  } else {
    const spacer = document.createElement("span");
    spacer.className = "tree-spacer";
    row.append(spacer);
  }
  button.type = "button";
  button.className = "result";
  button.classList.toggle("selected", result.path === selectedPath);
  if (result.path === selectedPath) button.setAttribute("aria-current", "true");
  button.dataset.action = "select";
  button.dataset.path = result.path;
  content.className = "result-text";
  name.className = "result-name";
  name.textContent = result.name;
  path.className = "result-path mono";
  path.textContent = result.path;
  content.append(name, path);
  button.append(
    icon(result.leaf === null ? "lock-keyhole" : result.leaf ? "file" : entry.open ? "folder-open" : "folder"),
    content,
  );
  row.append(button);
  item.append(row);
  if (entry.open && (entry.loading || entry.error || entry.children?.length)) {
    const children = list();
    if (entry.loading) children.append(treeMessage("正在加载…"));
    if (entry.error) children.append(treeMessage(entry.error));
    for (const child of entry.children ?? []) children.append(treeItem(child));
    item.append(children);
  }
  return item;
}

function renderNavigation() {
  const focus = document.activeElement;
  const hadFocus = navigation.contains(focus) && focus.dataset.action;
  const tree = list();
  const search = searchState;
  let count = "";
  $("navigation-label").textContent = search ? "搜索结果" : "节点树";
  const root = entries.get("/");
  if (search) {
    for (const result of search.results) tree.append(searchItem(result));
    if (search.loading) tree.append(treeMessage("正在搜索…"));
    else if (search.error) tree.append(treeMessage(search.error));
    else if (!search.results.length && !search.after) tree.append(treeMessage("未找到匹配节点"));
    if (search.results.length || (!search.loading && !search.error && !search.after)) {
      count = `${search.results.length} 项`;
    } else if (search.scanned) {
      count = `已检查 ${search.scanned} 个节点`;
    }
    if (search.inaccessible) {
      tree.append(treeMessage(`${search.inaccessible} 个节点的子节点列表无法访问`));
    }
  } else if (root) {
    tree.append(treeItem(root));
  }
  $("navigation-count").textContent = count;
  navigation.replaceChildren(tree);
  if (search && !search.loading && search.after) {
    const more = document.createElement("button");
    more.type = "button";
    more.className = "button more-results";
    more.dataset.action = "more";
    more.textContent = "继续搜索";
    navigation.append(more);
  }
  if (hadFocus) {
    for (const button of navigation.querySelectorAll("button[data-action]")) {
      if (button.dataset.action === focus.dataset.action && button.dataset.path === focus.dataset.path) {
        button.focus({ preventScroll: true });
        break;
      }
    }
  }
}

function clearSearch() {
  searchState = null;
  $("query").value = "";
  $("leaves").checked = false;
  $("regex").checked = false;
  $("clear-search").hidden = true;
  renderNavigation();
  updateControls();
}

function compareLeafResults(first, second) {
  const firstName = first.sort_name ?? first.name.toLowerCase();
  const secondName = second.sort_name ?? second.name.toLowerCase();
  if (firstName !== secondName) return firstName < secondName ? -1 : 1;
  if (first.name !== second.name) return first.name < second.name ? -1 : 1;
  if (first.path !== second.path) return first.path < second.path ? -1 : 1;
  return 0;
}

async function runSearch(append = false) {
  if (!connected() || mutationBusy) return;
  if (!append) {
    const q = $("query").value.trim();
    const leaves = $("leaves").checked ? "1" : "0";
    const regex = $("regex").checked ? "1" : "0";
    if (!q && leaves === "0") {
      clearSearch();
      return;
    }
    searchState = {
      q, leaves, regex, root: selectedPath ?? "/", results: [], after: null, scanned: 0, inaccessible: 0,
    };
  }
  const search = searchState;
  if (!search || search.loading || (append && !search.after)) return;
  search.loading = true;
  search.error = "";
  $("clear-search").hidden = false;
  renderNavigation();
  try {
    while (searchState === search && connected()) {
      const parameters = { q: search.q, leaves: search.leaves, regex: search.regex, root: search.root };
      if (search.after !== null) parameters.after = search.after;
      const page = await api("search", { parameters });
      if (searchState !== search) return;
      search.results.push(...page.nodes);
      if (search.leaves === "1" && page.nodes.length) search.results.sort(compareLeafResults);
      search.after = page.after;
      search.scanned += page.scanned;
      search.inaccessible += page.inaccessible;
      if (page.nodes.length || !search.after) break;
      renderNavigation();
    }
  } catch (error) {
    search.error = messageFor(error);
  } finally {
    search.loading = false;
    if (searchState === search) renderNavigation();
  }
}

async function locatePath(path, { refreshParent = false, expandTarget = false } = {}) {
  const expectedId = connection.id;
  clearSearch();
  let entry = entries.get("/");
  const parts = path === "/" ? [] : path.slice(1).split("/");
  for (const [index, part] of parts.entries()) {
    if (connection.id !== expectedId) return;
    if (!entry) break;
    entry.open = true;
    let child = entry.children?.find((item) => item.name === part);
    if (!child || (refreshParent && index === parts.length - 1)) {
      await loadChildren(entry);
      child = entry.children?.find((item) => item.name === part);
    }
    entry = child;
  }
  if (connection.id !== expectedId) return;
  renderNavigation();
  if (!entry) {
    notify("当前树中无法定位该节点。", true);
    return;
  }
  if (expandTarget) {
    entry.open = true;
    await loadChildren(entry);
  }
  if (connection.id !== expectedId) return;
  const selected = [...navigation.querySelectorAll(".tree-select")].find((el) => el.dataset.path === path);
  selected?.scrollIntoView({ block: "nearest" });
}

function setEncoding(encoding) {
  editingEncoding = encoding;
  encodingInput.value = encoding;
}

function setEditorValue(value) {
  valueInput.value = value;
  draftValue = value;
  lineEndingSource = editingEncoding !== "base64" && value.includes("\r") ? value : "";
}

function restoreLineEndings(value, source) {
  const lineBreak = /\r\n?|\n/g;
  const endings = source.match(lineBreak);
  const fallback = endings[0];
  if (endings.every((ending) => ending === fallback)) return value.replace(/\n/g, fallback);

  // Keep the endings of matching lines on both sides of edits in mixed files.
  const oldLines = source.split(lineBreak);
  const newLines = value.split("\n");
  let oldEnd = endings.length;
  let newEnd = newLines.length - 1;
  let start = 0;
  while (start < oldEnd && start < newEnd && oldLines[start] === newLines[start]) start += 1;
  while (oldEnd > start && newEnd > start && oldLines[oldEnd] === newLines[newEnd]) {
    oldEnd -= 1;
    newEnd -= 1;
  }
  let line = 0;
  return value.replace(/\n/g, () => {
    const index = line++;
    if (index >= newEnd) return endings[oldEnd + index - newEnd];
    return index < oldEnd ? endings[index] : fallback;
  });
}

function renderNode() {
  if (node.encoding === "base64") {
    try {
      node.value = decodeUtf8Base64(node.value);
      node.encoding = "utf8";
    } catch {
      // Older running backends can report CRLF text as Base64.
    }
  }
  $("empty-detail").hidden = true;
  $("node-detail").hidden = false;
  const root = node.path === "/";
  const directory = root || node.num_children > 0;
  $("node-name").textContent = root ? "根节点" : node.name;
  $("node-kind").replaceChildren(icon(node.protected ? "lock-keyhole" : root || node.num_children ? "folder" : "file"));
  $("export-action-icon").replaceChildren(icon(directory ? "folder-down" : "download"));
  $("export-action-label").textContent = directory ? "下载目录" : "下载文件";
  $("node-kind").title = node.protected ? "系统节点" : node.ephemeral ? "临时节点" : "持久节点";
  $("node-path").textContent = node.path;
  $("meta-version").textContent = node.version;
  $("meta-size").textContent = `${node.data_length} B`;
  $("meta-children").textContent = node.num_children;
  $("meta-modified").textContent = dateFormat.format(node.modified_at);
  setEncoding(node.encoding);
  setEditorValue(node.value);
  originalValue = node.value;
  updateEditor();
  renderNavigation();
}

async function selectNode(path) {
  selectedPath = path;
  const request = ++detailRequest;
  renderNavigation();
  showEmpty("正在读取…", "loader-circle");
  try {
    const next = await api("node", { parameters: { path } });
    if (request !== detailRequest) return;
    node = next;
    renderNode();
  } catch (error) {
    if (request === detailRequest) showEmpty("无法读取节点", "circle-alert", messageFor(error), true);
  }
}

function updateEditor() {
  $("editor-status").textContent = node?.protected ? "只读" : dirty() ? "有未保存修改" : "";
  updateControls();
}

function encodeBytes(bytes) {
  let binary = "";
  for (let offset = 0; offset < bytes.length; offset += 8192) {
    binary += String.fromCharCode(...bytes.subarray(offset, offset + 8192));
  }
  return btoa(binary);
}

async function convertEncoding(value, from, to) {
  if (from === to) return value;
  const result = await api("node/encoding", {
    method: "POST",
    body: { value, encoding: from, target_encoding: to },
  });
  return result.value;
}

function decodeUtf8Base64(value) {
  let text;
  try {
    const bytes = Uint8Array.from(atob(value.replace(/\s+/g, "")), (character) => character.charCodeAt(0));
    text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
  } catch {
    throw new Error("invalid_text");
  }
  if (/[\u0000-\u0008\u000b-\u000c\u000e-\u001f\u007f-\u009f]/.test(text)) throw new Error("invalid_text");
  return text;
}

function setDialogBusy(dialog, busy) {
  for (const button of dialog.querySelectorAll("button")) button.disabled = busy;
  for (const control of dialog.querySelectorAll("input, select, textarea")) control.disabled = busy;
  dialog.dataset.busy = busy;
}

async function changeConnection(disconnect) {
  if (connectionBusy || !allowDiscard()) return;
  const payload = {
    hosts: hostsInput.value,
    username: $("auth-options").open ? $("username").value : "",
    password: $("auth-options").open ? $("password").value : "",
  };
  connectionBusy = true;
  statusRequest += 1;
  updateControls();
  setMessage($("connection-error"), "");
  setDialogBusy(connectionDialog, true);
  $("connect-label").textContent = disconnect ? "正在断开…" : "正在连接…";
  try {
    const next = await api("connection", { method: disconnect ? "DELETE" : "POST", body: payload });
    connectionDialog.close();
    applyConnection(next);
    if (next.history_save_failed) notify("已连接，但连接历史保存失败。", true);
  } catch (error) {
    setMessage($("connection-error"), messageFor(error));
  } finally {
    connectionBusy = false;
    $("connect-label").textContent = "连接";
    setDialogBusy(connectionDialog, false);
    updateControls();
    void pollStatus();
  }
}

async function changeNode(method, payload, dialog, errorElement, onSuccess, formatError = messageFor) {
  const expectedId = connection.id;
  mutationBusy = true;
  updateControls();
  if (dialog) setDialogBusy(dialog, true);
  if (errorElement) setMessage(errorElement, "");
  try {
    const result = await api("node", { method, body: payload });
    if (expectedId !== connection.id) return;
    if (dialog) dialog.close();
    onSuccess(result);
  } catch (error) {
    if (expectedId === connection.id) {
      if (errorElement) setMessage(errorElement, formatError(error));
      else notify(formatError(error), true);
    }
  } finally {
    mutationBusy = false;
    if (dialog) setDialogBusy(dialog, false);
    updateControls();
  }
}

document.querySelectorAll("[data-close]").forEach((button) => {
  button.addEventListener("click", () => $(button.dataset.close).close());
});
for (const dialog of [connectionDialog, createDialog, importDialog, deleteDialog].filter(Boolean)) {
  dialog.addEventListener("cancel", (event) => {
    if (dialog.dataset.busy === "true") event.preventDefault();
  });
}
connectionDialog.addEventListener("close", () => { $("password").value = ""; });

$("open-connection").addEventListener("click", () => {
  hostsEdited = false;
  prefillHosts();
  historySelect.value = "";
  $("auth-options").open = false;
  $("disconnect").hidden = !connection.id;
  setMessage($("connection-error"), "");
  connectionDialog.showModal();
  void pollStatus();
});
hostsInput.addEventListener("input", () => {
  hostsEdited = true;
  historySelect.value = "";
});
historySelect.addEventListener("change", () => {
  if (!historySelect.value) return;
  hostsEdited = true;
  hostsInput.value = historySelect.value;
});
$("connection-form").addEventListener("submit", (event) => {
  event.preventDefault();
  void changeConnection(false);
});
$("disconnect").addEventListener("click", () => { void changeConnection(true); });

$("query").addEventListener("input", () => {
  $("clear-search").hidden = !($("query").value || searchState);
  updateControls();
});
$("search-form").addEventListener("submit", (event) => {
  event.preventDefault();
  void runSearch();
});
$("leaves").addEventListener("change", () => {
  updateControls();
  void runSearch();
});
$("regex").addEventListener("change", () => {
  updateControls();
  if ($("query").value.trim()) void runSearch();
});
$("clear-search").addEventListener("click", () => {
  clearSearch();
  $("query").focus();
});
$("refresh-tree").addEventListener("click", () => {
  if (searchState) {
    void runSearch();
    return;
  }
  for (const entry of entries.values()) {
    if (entry.open || entry.path === "/") void loadChildren(entry);
  }
});
navigation.addEventListener("click", (event) => {
  const button = event.target.closest("button[data-action]");
  if (!button || !connected() || mutationBusy || connectionBusy) return;
  const { action, path } = button.dataset;
  if (action === "more") void runSearch(true);
  if (action === "select" && (selectedPath !== path || node === null) && allowDiscard()) void selectNode(path);
  if (action === "toggle") {
    const entry = entries.get(path);
    entry.open = !entry.open;
    renderNavigation();
    if (entry.open && !entry.loading && (entry.children === null || entry.error)) void loadChildren(entry);
  }
});
$("locate-node").addEventListener("click", () => { void locatePath(node.path); });
$("copy-path").addEventListener("click", async () => {
  try {
    await navigator.clipboard.writeText(node.path);
    notify("已复制路径");
  } catch {
    notify("复制失败，请手动选择路径。", true);
  }
});
for (const id of ["refresh-node", "retry-detail"]) {
  $(id).addEventListener("click", () => {
    if (selectedPath !== null && allowDiscard()) void selectNode(selectedPath);
  });
}

valueInput.addEventListener("input", () => {
  const value = valueInput.value;
  draftValue = lineEndingSource ? restoreLineEndings(value, lineEndingSource) : value;
  updateEditor();
});
editor.addEventListener("change", async (event) => {
  if (event.target !== encodingInput || node === null || encodingNode === node) return;
  const next = event.target.value;
  const current = node;
  const wasDirty = dirty();
  encodingNode = current;
  setEncoding(editingEncoding);
  updateControls();
  try {
    const value = await convertEncoding(draftValue, editingEncoding, next);
    if (node !== current) return;
    let original = value;
    if (wasDirty) {
      try {
        original = await convertEncoding(current.value, current.encoding, next);
      } catch (error) {
        if (error.message !== "invalid_text") throw error;
        original = null;
      }
    }
    if (node !== current) return;
    originalValue = original;
    setEncoding(next);
    setEditorValue(value);
  } catch (error) {
    if (node === current) notify(messageFor(error), true);
  } finally {
    if (encodingNode === current) encodingNode = null;
    if (node === current) updateEditor();
  }
});
$("reset-node").addEventListener("click", renderNode);
editor.addEventListener("submit", (event) => {
  event.preventDefault();
  if ($("save-node").disabled) return;
  const payload = { path: node.path, version: node.version, value: draftValue, encoding: editingEncoding };
  void changeNode("PUT", payload, null, null, (saved) => {
    node = saved;
    renderNode();
    notify("节点数据已保存");
  });
});
window.addEventListener("beforeunload", (event) => {
  if (dirty()) {
    event.preventDefault();
    event.returnValue = true;
  }
});

$("open-create").addEventListener("click", () => {
  $("create-parent").textContent = node.path;
  $("create-form").reset();
  setMessage($("create-error"), "");
  createDialog.showModal();
});
$("create-form").addEventListener("submit", (event) => {
  event.preventDefault();
  if (mutationBusy || !connected() || !allowDiscard()) return;
  const payload = {
    parent: node.path,
    name: $("create-name").value,
    value: $("create-value").value,
    encoding: $("create-encoding").value,
  };
  void changeNode("POST", payload, createDialog, $("create-error"), ({ path }) => {
    void selectNode(path);
    void locatePath(path, { refreshParent: true });
    notify("子节点已创建");
  });
});

const importRequestLimit = 8 * 1024 * 1024;
const importNodeLimit = 4096;

async function readDirectory(root) {
  const source = { name: root.name, directories: [], files: [] };
  const pending = [{ handle: root, path: "" }];
  while (pending.length) {
    const { handle, path } = pending.pop();
    for await (const entry of handle.values()) {
      if (source.directories.length + source.files.length + 1 >= importNodeLimit) {
        throw new Error("import_too_many_nodes");
      }
      const relative = path ? `${path}/${entry.name}` : entry.name;
      if (entry.kind === "directory") {
        source.directories.push(relative);
        pending.push({ handle: entry, path: relative });
      } else {
        try {
          source.files.push({ path: relative, file: await entry.getFile() });
        } catch {
          throw apiError({ error: "import_file_incomplete", path: relative });
        }
      }
    }
  }
  return source;
}

function readFolderFiles(files) {
  if (!files.length) throw new Error("import_no_files");
  const source = { name: files[0].webkitRelativePath.split("/")[0], directories: [], files: [] };
  const prefix = `${source.name}/`;
  const directories = new Set();
  for (const file of files) {
    if (!source.name || !file.webkitRelativePath.startsWith(prefix)) throw new Error("invalid_import");
    const path = file.webkitRelativePath.slice(prefix.length);
    source.files.push({ path, file });
    for (let end = path.lastIndexOf("/"); end > 0; end = path.lastIndexOf("/", end - 1)) {
      const directory = path.slice(0, end);
      if (directories.has(directory)) break;
      directories.add(directory);
    }
    if (source.files.length + directories.size + 1 > importNodeLimit) throw new Error("import_too_many_nodes");
  }
  source.directories = [...directories];
  return source;
}

function renderImport() {
  const source = directoryImport?.source;
  const parent = $("import-parent").value;
  const directoryCount = source?.directories?.length ?? source?.directory_count;
  const fileCount = source?.files?.length ?? source?.file_count;
  const summary = source
    ? `${source.zip?.name ?? source.name} · ${directoryCount} 个子目录 · ${fileCount} 个文件`
    : "";
  setMessage($("import-source"), summary);
  $("import-target").hidden = !source;
  $("import-path").textContent = source ? `${parent.replace(/\/$/, "")}/${source.name}` : "";
  updateControls();
}

function chooseImportSource(state, source) {
  const input = $("import-parent");
  if (input.value === state.suggestedParent) {
    const anchor = state.anchor;
    state.suggestedParent = anchor.endsWith(`/${source.name}`)
      ? anchor.slice(0, anchor.lastIndexOf("/")) || "/"
      : anchor;
    input.value = state.suggestedParent;
  }
  state.source = source;
  setMessage($("import-error"), "");
  renderImport();
}

function importError(error) {
  const details = error.details ?? {};
  const path = details.path ? `（${details.path}）` : "";
  const partial = details.created || details.updated
    ? `已确认新建 ${details.created} 个节点，更新 ${details.updated} 个节点。`
    : "";
  return `${path}${messageFor(error)}${partial}`;
}

function requestZipImport(zip, connectionId, parameters) {
  return api("import/zip", {
    method: "POST",
    parameters: { filename: zip.name, ...parameters },
    contentType: "application/zip",
    body: zip.data,
    connectionId,
  });
}

async function directoryImportPayload({ name, directories, files }, parent) {
  let size = 0;
  for (const { path, file } of files) {
    if (file.size >= 1024 * 1024) {
      throw apiError({ error: "import_file_too_large", path });
    }
    size += 4 * Math.ceil(file.size / 3);
    if (size >= importRequestLimit) throw new Error("import_request_too_large");
  }
  const payload = { parent, name, directories, files: [] };
  for (const { path, file } of files) {
    let bytes;
    try {
      bytes = new Uint8Array(await file.arrayBuffer());
    } catch {
      throw apiError({ error: "import_file_incomplete", path });
    }
    if (bytes.length !== file.size) throw apiError({ error: "import_file_incomplete", path });
    payload.files.push({ path, size: file.size, value: encodeBytes(bytes) });
  }
  return payload;
}

async function submitImport() {
  const state = directoryImport;
  if ($("import-submit").disabled || !allowDiscard()) return;
  const parent = $("import-parent").value;
  const source = state.source;
  mutationBusy = true;
  setDialogBusy(importDialog, true);
  setMessage($("import-error"), "");
  $("import-caption").textContent = "正在导入…";
  updateControls();
  try {
    const payload = source.zip ? null : await directoryImportPayload(source, parent);
    if (!importDialog.open || state !== directoryImport || state.connectionId !== connection.id) return;
    const result = source.zip
      ? await requestZipImport(source.zip, state.connectionId, { parent })
      : await api("import", { method: "POST", body: payload, connectionId: state.connectionId });
    if (state.connectionId !== connection.id) return;
    importDialog.close();
    entries.clear();
    const root = treeEntry({ name: "/", path: "/" });
    root.open = true;
    void selectNode(result.path);
    void locatePath(result.path, { expandTarget: true });
    notify(`导入完成。新建 ${result.created}，更新 ${result.updated}，无变化 ${result.unchanged}。`);
  } catch (error) {
    if (state === directoryImport) setMessage($("import-error"), importError(error));
  } finally {
    mutationBusy = false;
    setDialogBusy(importDialog, false);
    $("import-caption").textContent = "导入";
    updateControls();
  }
}

$("open-import")?.addEventListener("click", () => {
  directoryImport = { connectionId: connection.id, source: null, anchor: node.path, suggestedParent: node.path };
  $("import-form").reset();
  setDialogBusy(importDialog, false);
  $("import-parent").value = node.path;
  setMessage($("import-error"), "");
  importDialog.showModal();
  renderImport();
});
importDialog?.addEventListener("close", () => {
  // A delayed close event must not clear a newly opened dialog.
  if (!importDialog.open) directoryImport = null;
});
$("import-parent")?.addEventListener("input", renderImport);
$("choose-folder")?.addEventListener("click", () => $("import-files").click());
const chooseFolderWithEmpty = $("choose-folder-with-empty");
if (chooseFolderWithEmpty && window.showDirectoryPicker) chooseFolderWithEmpty.hidden = false;
chooseFolderWithEmpty?.addEventListener("click", async () => {
  const state = directoryImport;
  try {
    const handle = await window.showDirectoryPicker({ mode: "read" });
    if (state !== directoryImport || !importDialog.open) return;
    state.source = null;
    setMessage($("import-error"), "");
    setDialogBusy(importDialog, true);
    renderImport();
    try {
      const source = await readDirectory(handle);
      if (state === directoryImport && importDialog.open) chooseImportSource(state, source);
    } finally {
      setDialogBusy(importDialog, false);
      updateControls();
    }
  } catch (error) {
    if (state !== directoryImport || !importDialog.open || error.name === "AbortError") return;
    const failure = error instanceof DOMException ? new Error("import_directory_unreadable") : error;
    setMessage($("import-error"), importError(failure));
  }
});
$("import-files")?.addEventListener("change", (event) => {
  if (!directoryImport) return;
  directoryImport.source = null;
  try {
    chooseImportSource(directoryImport, readFolderFiles(event.target.files));
  } catch (error) {
    setMessage($("import-error"), importError(error));
    renderImport();
  } finally {
    event.target.value = "";
  }
});
$("choose-import-zip")?.addEventListener("click", () => $("import-zip-file").click());
$("import-zip-file")?.addEventListener("change", async (event) => {
  const input = event.target;
  const file = input.files[0];
  input.value = "";
  const state = directoryImport;
  if (!file || !state || !importDialog.open) return;

  state.source = null;
  setDialogBusy(importDialog, true);
  setMessage($("import-error"), "");
  renderImport();
  setMessage($("import-source"), "正在读取 ZIP…");
  try {
    if (file.size > importRequestLimit) throw new Error("import_request_too_large");
    let data;
    try {
      data = await file.arrayBuffer();
    } catch {
      throw apiError({ error: "import_file_incomplete", path: file.name });
    }
    if (data.byteLength !== file.size) throw apiError({ error: "import_file_incomplete", path: file.name });
    if (state !== directoryImport || !importDialog.open) return;
    const zip = { name: file.name, data };
    const source = await requestZipImport(zip, state.connectionId, { preview: "1" });
    if (state === directoryImport && importDialog.open) chooseImportSource(state, { ...source, zip });
  } catch (error) {
    if (state === directoryImport && importDialog.open) setMessage($("import-error"), importError(error));
  } finally {
    if (state === directoryImport) {
      setDialogBusy(importDialog, false);
      renderImport();
    }
  }
});
$("import-form")?.addEventListener("submit", (event) => {
  event.preventDefault();
  void submitImport();
});

async function* exportRecords(response) {
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) return;
      buffer += decoder.decode(value, { stream: true });
      let end;
      while ((end = buffer.indexOf("\n")) !== -1) {
        const record = JSON.parse(buffer.slice(0, end));
        buffer = buffer.slice(end + 1);
        if (record.error) throw apiError(record);
        yield record;
      }
    }
  } finally {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
}

function exportBytes(value) {
  return Uint8Array.from(atob(value), (character) => character.charCodeAt(0));
}

function saveExportZip(name, chunks) {
  const url = URL.createObjectURL(new Blob(chunks, { type: "application/zip" }));
  const link = document.createElement("a");
  link.href = url;
  link.download = `${name}.zip`;
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 30_000);
}

function exportProgress(status, path = "") {
  $("export-status").textContent = status;
  const current = $("export-current");
  current.textContent = path;
  current.title = path;
}

async function submitExport() {
  if ($("export-start").disabled) return;
  const target = exportTarget;
  const controller = new AbortController();
  const { signal } = controller;
  target.controller = controller;
  const meter = $("export-meter");
  meter.removeAttribute("value");
  meter.hidden = false;
  exportProgress("正在扫描节点…");
  $("export-progress").hidden = false;
  $("export-close").textContent = "取消下载";
  $("export-close-icon").disabled = true;
  setMessage($("export-error"), "");
  updateControls();

  const chunks = [];
  let name;
  let current = target.path;
  let total = 0;
  let completed = 0;
  try {
    const response = await apiResponse("export", {
      parameters: { path: target.path, zip: "1" },
      accept: "application/x-ndjson",
      connectionId: target.connectionId,
      signal,
    });
    for await (const record of exportRecords(response)) {
      if (signal.aborted) throw signal.reason;
      switch (record.type) {
        case "scan":
          exportProgress(`正在扫描节点，已发现 ${record.scanned} 个`);
          break;
        case "start":
          name = record.name;
          total = record.total;
          meter.max = total;
          meter.value = 0;
          exportProgress(`正在打包 0 / ${total} 个节点`);
          break;
        case "entry":
          current = record.path;
          chunks.push(exportBytes(record.value));
          meter.value = ++completed;
          exportProgress(`已打包 ${completed} / ${total} 个节点`, current);
          break;
        case "done":
          if (!total || completed !== total) throw new Error("export_incomplete");
          chunks.push(exportBytes(record.value));
          saveExportZip(name, chunks);
          exportProgress("ZIP 已交给浏览器下载");
          return;
      }
    }
    throw new Error("export_incomplete");
  } catch (error) {
    if (signal.aborted) {
      exportProgress("下载已取消");
    } else {
      const path = error.details?.path ?? current;
      const reason = error instanceof TypeError ? messages.export_incomplete : messageFor(error);
      exportProgress("");
      setMessage($("export-error"), `（${path}）${reason}`);
    }
    meter.hidden = !total;
  } finally {
    target.controller = null;
    $("export-close").textContent = "关闭";
    $("export-close-icon").disabled = false;
    updateControls();
  }
}

$("open-export").addEventListener("click", () => {
  exportTarget = { path: node.path, connectionId: connection.id, controller: null };
  $("export-dialog-title").textContent = $("export-action-label").textContent;
  $("export-path").textContent = node.path;
  $("export-progress").hidden = true;
  setMessage($("export-error"), "");
  exportDialog.showModal();
  updateControls();
});
$("export-start").addEventListener("click", () => { void submitExport(); });
$("export-close-icon").addEventListener("click", () => exportDialog.close());
$("export-close").addEventListener("click", () => {
  if (exportTarget.controller) exportTarget.controller.abort();
  else exportDialog.close();
});
exportDialog.addEventListener("cancel", (event) => {
  if (!exportTarget?.controller) return;
  event.preventDefault();
  exportTarget.controller.abort();
});

$("open-delete").addEventListener("click", () => {
  const recursive = node.num_children > 0;
  deleteTarget = { path: node.path, version: node.version, recursive };
  $("delete-dialog-title").textContent = recursive ? "删除子树？" : "删除节点？";
  $("delete-path").textContent = deleteTarget.path;
  $("delete-warning").textContent = recursive
    ? "将删除此节点及其下的全部节点，删除后无法恢复。"
    : "删除后无法恢复节点数据。";
  $("delete-caption").textContent = recursive ? "删除子树" : "删除";
  setMessage($("delete-error"), "");
  deleteDialog.showModal();
});
$("delete-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  if (mutationBusy || !connected() || !deleteDialog.open) return;
  const caption = $("delete-caption");
  const label = caption.textContent;
  caption.textContent = "正在删除…";
  await changeNode("DELETE", deleteTarget, deleteDialog, $("delete-error"), ({ path, deleted }) => {
    const isDeleted = (candidate) => candidate === path || candidate.startsWith(`${path}/`);
    const parentPath = path.slice(0, path.lastIndexOf("/")) || "/";
    const parent = entries.get(parentPath);
    if (parent) {
      parent.children = parent.children?.filter((entry) => entry.path !== path) ?? null;
      void loadChildren(parent);
    }
    for (const candidate of entries.keys()) {
      if (isDeleted(candidate)) entries.delete(candidate);
    }
    if (searchState) {
      searchState = {
        ...searchState,
        results: searchState.results.filter((result) => !isDeleted(result.path)),
        loading: false,
      };
    }
    void selectNode(parentPath);
    notify(deleted > 1 ? `已删除 ${deleted} 个节点` : "节点已删除");
  }, (error) => {
    const path = error.details?.path;
    const location = path ? `（${path}）` : "";
    const deleted = error.details?.deleted;
    const progress = deleted ? `已删除 ${deleted} 个节点，请刷新节点树。` : "";
    return `${location}${messageFor(error)}${progress}`;
  });
  caption.textContent = label;
});

updateControls();
void pollStatus();
setInterval(pollStatus, 4000);
