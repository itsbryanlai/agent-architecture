// Conveniences only: every page works without this file.

// Copy buttons.
document.addEventListener("click", function (event) {
  var button = event.target.closest("[data-copy]");
  if (!button) { return; }
  var source = document.getElementById(button.getAttribute("data-copy"));
  if (!source) { return; }
  if (navigator.clipboard && window.isSecureContext) {
    navigator.clipboard.writeText(source.textContent).then(function () {
      button.textContent = "Copied";
    });
  } else {
    var range = document.createRange();
    range.selectNodeContents(source);
    var selection = window.getSelection();
    selection.removeAllRanges();
    selection.addRange(range);
  }
});

// A part of the page that opens over the rest by its address: the menu on a phone (#menu), and
// "Your agent" beside a conversation (#panel). While it is open, what it covers takes no focus,
// and Escape closes it.
function opensOver(id, link, narrow, covered, first, closed) {
  var part = document.getElementById(id);
  var opener = document.querySelector(link);
  if (!part || !opener) { return; }
  var small = window.matchMedia(narrow);
  var behind = document.querySelectorAll(covered);
  var open = false;
  function update() {
    var now = small.matches && window.location.hash === "#" + id;
    if (now === open) { return; }
    open = now;
    behind.forEach(function (one) { one.inert = open; });
    (open ? part.querySelector(first) : opener).focus();
  }
  window.addEventListener("hashchange", update);
  small.addEventListener("change", update);
  document.addEventListener("keydown", function (event) {
    if (open && event.key === "Escape") { window.location.hash = closed; }
  });
  update();
}
opensOver("menu", "a.menu", "(max-width: 699px)", ".stage, .skip", "nav a", "main");
opensOver("panel", "a.open-panel", "(max-width: 899px)", ".conv, .side, .mtop, .skip", "a", "end");

// The questions that are open, the one opened last at the end.
var questions = Array.from(document.querySelectorAll("details.confirm[open]"));
document.addEventListener("toggle", function (event) {
  if (!event.target.matches("details.confirm")) { return; }
  questions = questions.filter(function (one) { return one !== event.target; });
  if (event.target.open) { questions.push(event.target); }
}, true);

// Escape closes the question a button opened and goes back to that button. Some browsers
// don't focus what is clicked, so with nothing focused it closes the one opened last.
document.addEventListener("keydown", function (event) {
  if (event.key !== "Escape") { return; }
  var question = event.target === document.body
    ? questions[questions.length - 1]
    : event.target.closest("details.confirm[open]");
  if (!question) { return; }
  question.open = false;
  question.querySelector("summary").focus();
});

// A link to a part of the page that is folded away opens it.
(function () {
  function show() {
    var id = window.location.hash.slice(1);
    var part = id && document.getElementById(id);
    var fold = part && part.closest("details:not([open])");
    if (fold) { fold.open = true; part.scrollIntoView(); }
  }
  window.addEventListener("hashchange", show);
  show();
})();

// Long lists of choices: a field that shows only the rows with the words typed. What was
// ticked stays ticked and stays in view.
document.querySelectorAll("[data-filter]").forEach(function (box) {
  var field = box.querySelector("input");
  var none = box.querySelector("[role=status]");
  var rows = document.getElementById(box.dataset.filter).children;
  box.hidden = false;
  field.addEventListener("input", function () {
    var words = field.value.trim().toLowerCase();
    var shown = 0;
    Array.prototype.forEach.call(rows, function (row) {
      var keep = row.textContent.toLowerCase().includes(words) || row.querySelector("input:checked");
      row.hidden = !keep;
      if (keep) { shown += 1; }
    });
    none.hidden = shown > 0;
  });
  field.addEventListener("keydown", function (event) {
    if (event.key === "Enter") { event.preventDefault(); }
  });
});

// The setup conversation: send without a reload, and look each second for what is new while an
// answer is being written. The server sends the changed parts of the page as it renders them;
// they are parsed apart and moved in, and no text is ever put together as markup here.
(function () {
  var talk = document.getElementById("talk");
  if (!talk) { return; }
  var log = document.getElementById("log");
  var scroller = document.getElementById("scroller");
  var lost = document.getElementById("lost");
  var say = document.getElementById("say");
  var last = Number(talk.dataset.last);
  var url = talk.dataset.url;
  var working = talk.dataset.working === "yes";
  var timer = null;
  var misses = 0;

  function toEnd() { scroller.scrollTop = scroller.scrollHeight; }

  function fetched(address, options) {
    options.headers = { "X-Fragment": "yes" };
    return fetch(address, options).then(function (response) {
      return response.text();
    }).then(function (text) {
      var news = new DOMParser().parseFromString(text, "text/html").getElementById("news");
      if (!news) { throw new Error("not a part of the page"); }
      return news;
    });
  }

  // The lines of a list by their IDs: a card that changed takes its own place again.
  function add(list, lines) {
    Array.from(lines.children).forEach(function (line) {
      var old = document.getElementById(line.id);
      if (old) { old.replaceWith(line); } else { list.append(line); }
    });
  }

  function show(news, mine) {
    var near = scroller.scrollHeight - scroller.scrollTop - scroller.clientHeight < 120;
    news.querySelectorAll("[data-part]").forEach(function (part) {
      var place = document.getElementById(part.dataset.part);
      if (place) { place.replaceChildren.apply(place, Array.from(part.childNodes)); }
    });
    if (!news.dataset.url) { return; }
    if (!url) {
      url = news.dataset.url;
      document.getElementById("composer").action = url;
      history.replaceState(null, "", url);
    }
    var lines = news.querySelector("[data-lines]");
    var hello = document.getElementById("hello");
    if (hello && lines && lines.children.length) { hello.remove(); }
    if (lines) {
      var here = Array.from(lines.querySelectorAll("[data-try-here]")).pop();
      add(log, lines);
      var zone = news.querySelector("[data-zone] > *") || document.getElementById("try");
      if (zone && here) { here.after(zone); } else if (zone && !zone.isConnected) { log.append(zone); }
      var tried = news.querySelector("[data-tried-lines]");
      if (tried && document.getElementById("tried")) { add(document.getElementById("tried"), tried); }
    }
    last = Math.max(last, Number(news.dataset.last));
    var box = document.getElementById("try");
    if (box) { box.dataset.last = Math.max(Number(box.dataset.last), Number(news.dataset.tried)); }
    working = news.dataset.working === "yes";
    if (mine === "talk" || (near && lines && mine !== "try")) { toEnd(); }
    if (mine === "try" && box) { document.getElementById("try-end").scrollIntoView({ block: "nearest" }); }
  }

  function have() {
    var box = document.getElementById("try");
    return box ? { after: last, tried: box.dataset.last } : { after: last };
  }

  function look() {
    clearTimeout(timer);
    if (!working || !url || document.hidden) { return; }
    timer = setTimeout(function () {
      fetched(url + "/messages?" + new URLSearchParams(have()), {}).then(function (news) {
        misses = 0;
        show(news, "");
        look();
      }).catch(function () {
        misses += 1;
        if (misses < 5) { look(); } else { lost.hidden = false; }
      });
    }, 1000);
  }
  document.addEventListener("visibilitychange", look);

  // The token makes a repeat of the same words one message, so other words need another.
  function token(form, text) {
    var field = form.elements.request_id;
    if (form.dataset.sent !== undefined && form.dataset.sent !== text) {
      field.value = Array.from(crypto.getRandomValues(new Uint8Array(16)), function (byte) {
        return byte.toString(16).padStart(2, "0");
      }).join("");
    }
    form.dataset.sent = text;
  }

  document.addEventListener("submit", function (event) {
    var form = event.target;
    var by = event.submitter;
    var pressed = by && by.name === "do" && (by.value === "declined" || by.value === "done");
    if (!talk.contains(form) || !(form.dataset.send || pressed)) { return; }
    event.preventDefault();
    if (form.dataset.busy) { return; }
    var box = form.querySelector("textarea");
    var text = box ? box.value : "";
    if (box && !text.trim()) { return; }
    if (box) { token(form, text); }
    var fields = new URLSearchParams(new FormData(form));
    if (pressed) { fields.set("do", by.value); }
    Object.entries(have()).forEach(function (pair) { fields.set(pair[0], pair[1]); });
    form.dataset.busy = "yes";
    lost.hidden = true;
    fetched(form.action, { method: "POST", body: fields }).then(function (news) {
      show(news, form.dataset.send || "talk");
      if (box && !news.dataset.refused) {
        // Words added while this was on its way stay.
        if (box.value === text) { box.value = ""; }
        form.dataset.sent = "";
      }
      if (!box && document.activeElement === document.body) { say.focus(); }
      misses = 0;
      look();
    }).catch(function () {
      lost.hidden = false;
    }).then(function () { delete form.dataset.busy; });
  });

  // Enter sends and Shift+Enter starts a line; on a phone Enter starts a line.
  talk.addEventListener("keydown", function (event) {
    if (event.key !== "Enter" || event.shiftKey || event.isComposing || !event.target.closest(".composer")) { return; }
    if (window.matchMedia("(pointer: coarse)").matches) { return; }
    event.preventDefault();
    event.target.form.requestSubmit();
  });

  // A suggested question goes into the Try box, for the person to send.
  talk.addEventListener("click", function (event) {
    var link = event.target.closest("[data-ask]");
    var question = document.getElementById("question");
    if (!link || !question) { return; }
    event.preventDefault();
    question.value = link.textContent;
    question.focus();
  });

  if (!window.location.hash || window.location.hash === "#end") { toEnd(); }
  look();
})();
