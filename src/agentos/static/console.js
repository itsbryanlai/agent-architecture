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

// The changed parts of a page, as the server renders them for the script. Fails with ``said``
// when a page came that says why not, and without it when nothing came that the console wrote
// for this.
function fetched(address, options) {
  options.headers = { "X-Fragment": "yes" };
  return fetch(address, options).then(function (response) {
    return response.text().then(function (text) {
      var page = new DOMParser().parseFromString(text, "text/html");
      var news = page.getElementById("news");
      if (news) { return news; }
      var why = page.querySelector("main .error");
      var failed = new Error("not a part of the page");
      failed.refused = response.status >= 400 && response.status < 500;
      if (why && response.status < 500) { failed.said = why.textContent; }
      throw failed;
    });
  });
}

// A test run that is going: its counts and results appear as they come. Only those parts are
// replaced, so what is typed or open in the forms beside them stays. A question that is not on
// screen is left out, and none moves while someone looks. A page can have one such part for each
// kind of run.
function follow(latest) {
  var tests = latest.closest("section");
  var link = latest.querySelector("a");
  var going = true;
  var asking = false;
  var timer = null;
  var misses = 0;

  function put(part) {
    var row = part.closest("[data-case]");
    var within = !row ? tests : Array.from(tests.querySelectorAll("[data-case]")).filter(function (one) {
      return one.dataset.case === row.dataset.case;
    })[0];
    var place = within && within.querySelector("[data-part=" + part.dataset.part + "]");
    if (place && place.innerHTML !== part.innerHTML) {
      place.replaceChildren.apply(place, Array.from(part.childNodes));
    }
  }

  function trouble(words) {
    var why = document.createElement("p");
    why.className = "error";
    why.setAttribute("role", "alert");
    why.append(words + " ", link);
    latest.replaceChildren(why);
    latest.hidden = false;
  }

  function show(news) {
    misses = 0;
    going = news.dataset.running === "yes";
    latest.hidden = !news.querySelector("[data-part=run-latest]");
    news.querySelectorAll("[data-part]").forEach(put);
    if (news.dataset.running === "no") {
      tests.querySelectorAll("form button:disabled").forEach(function (one) {
        one.disabled = false;
      });
    }
  }

  function missed(failed) {
    misses += 1;
    going = !failed.refused;
    if (failed.refused) {
      trouble(failed.said || "The results can't be shown here.");
    } else if (misses === 3) {
      trouble("The console can't be reached just now. The results appear here once it answers.");
    }
  }

  function look() {
    clearTimeout(timer);
    if (!going || asking || document.hidden) { return; }
    timer = setTimeout(function () {
      asking = true;
      fetched(latest.dataset.url, {}).then(show, missed).then(function () {
        asking = false;
        look();
      });
    }, Math.min(30000, 2000 * Math.pow(2, misses)));
  }
  document.addEventListener("visibilitychange", look);
  latest.hidden = true;
  look();
}
document.querySelectorAll("[data-part=run-latest][data-url]").forEach(follow);

// The setup conversation: send without a reload, and look each second for what is new while an
// answer is being written. The server sends the changed parts of the page as it renders them;
// they are parsed apart and moved in, and no text is ever put together as markup here.
(function () {
  var talk = document.getElementById("talk");
  if (!talk) { return; }
  var log = document.getElementById("log");
  var scroller = document.getElementById("scroller");
  var lost = document.getElementById("lost");
  var refused = document.getElementById("refused");
  var say = document.getElementById("say");
  var last = Number(talk.dataset.last);
  var url = talk.dataset.url;
  var working = talk.dataset.working === "yes";
  var timer = null;
  var misses = 0;

  // The newest lines, and what follows them (the Try box) as far as those stay in view.
  function toEnd() {
    var most = scroller.scrollHeight - scroller.clientHeight;
    var newest = Array.from(log.children).slice(-2)[0];
    var place = document.getElementById("try-place");
    if (newest && place.children.length) {
      var top = newest.getBoundingClientRect().top - scroller.getBoundingClientRect().top;
      most = Math.min(most, scroller.scrollTop + top - 16);
    }
    scroller.scrollTop = most;
  }

  function missed(failed) {
    refused.hidden = !failed.said;
    if (failed.said) {
      refused.querySelector("span").textContent = failed.said;
      refused.querySelector("a").href = window.location.pathname;
      lost.hidden = true;
      working = false;
      return;
    }
    misses += 1;
  }

  // What was typed waits in this tab while the person signs in or loads the page again.
  var kept = "talk:" + talk.dataset.me + ":" + window.location.pathname;
  document.addEventListener("click", function (event) {
    if (!event.target.closest("[data-keep]")) { return; }
    var question = document.getElementById("question");
    try {
      window.sessionStorage.setItem("talk:" + talk.dataset.me + ":" + window.location.pathname,
        JSON.stringify([say.value, question ? question.value : ""]));
    } catch (none) { /* the browser keeps nothing: the words are lost, as on any reload */ }
  });
  try {
    var words = JSON.parse(window.sessionStorage.getItem(kept));
    window.sessionStorage.removeItem(kept);
    [say, document.getElementById("question")].forEach(function (box, i) {
      if (words && box && !box.value) { box.value = words[i]; }
    });
  } catch (none) { /* nothing was kept */ }

  // The lines of a list by their IDs: a card that changed takes its own place again.
  function add(list, lines) {
    Array.from(lines.children).forEach(function (line) {
      var old = document.getElementById(line.id);
      if (old) { old.replaceWith(line); } else { list.append(line); }
    });
  }

  // Put a part in its place. What was open in it stays open, and focus stays where it was.
  function put(place, part) {
    var open = Array.from(place.querySelectorAll("details[open] > summary"), function (one) {
      return one.textContent;
    });
    part.querySelectorAll("details > summary").forEach(function (one) {
      if (open.includes(one.textContent)) { one.parentNode.open = true; }
    });
    if (place.innerHTML === part.innerHTML) { return; }
    var able = "a, button, summary";
    var at = Array.from(place.querySelectorAll(able)).indexOf(document.activeElement);
    var name = at < 0 ? "" : document.activeElement.textContent;
    place.replaceChildren.apply(place, Array.from(part.childNodes));
    var again = Array.from(place.querySelectorAll(able)).filter(function (one) {
      return one.textContent === name;
    })[0];
    if (at >= 0 && again) { again.focus(); }
  }

  function show(news, mine) {
    var near = scroller.scrollHeight - scroller.scrollTop - scroller.clientHeight < 120;
    lost.hidden = true;
    refused.hidden = true;
    if (news.dataset.ended) { working = false; }
    news.querySelectorAll("[data-part]").forEach(function (part) {
      var place = document.getElementById(part.dataset.part);
      if (place) { put(place, part); }
    });
    if (!news.dataset.url) { return; }
    if (!url) {
      url = news.dataset.url;
      document.getElementById("composer").action = url;
      history.replaceState(null, "", url);
    }
    var lines = news.querySelector("[data-lines]");
    var answered = false;
    var hello = document.getElementById("hello");
    if (hello && lines && lines.children.length) { hello.remove(); }
    if (lines) {
      add(log, lines);
      var zone = news.querySelector("[data-zone] > *");
      if (zone && !document.getElementById("try")) { document.getElementById("try-place").append(zone); }
      var tried = news.querySelector("[data-tried-lines]");
      answered = Boolean(tried && tried.children.length);
      if (tried && document.getElementById("tried")) { add(document.getElementById("tried"), tried); }
    }
    last = Math.max(last, Number(news.dataset.last));
    var box = document.getElementById("try");
    if (box) { box.dataset.last = Math.max(Number(box.dataset.last), Number(news.dataset.tried)); }
    working = news.dataset.working === "yes";
    if (box && (mine === "try" || (answered && near))) {
      document.getElementById("try-end").scrollIntoView({ block: "nearest" });
    } else if (mine === "talk" || (near && lines && !(box && box.contains(document.activeElement)))) {
      toEnd();
    }
  }

  function have() {
    var box = document.getElementById("try");
    return box ? { after: last, tried: box.dataset.last } : { after: last };
  }

  // Each second while an answer is being written; less often, up to each half minute, while
  // the console does not answer.
  function look() {
    clearTimeout(timer);
    if (!working || !url || document.hidden) { return; }
    var wait = misses < 5 ? 1000 : Math.min(30000, 1000 * Math.pow(2, misses - 4));
    timer = setTimeout(function () {
      fetched(url + "/messages?" + new URLSearchParams(have()), {}).then(function (news) {
        misses = 0;
        show(news, "");
      }).catch(function (failed) {
        missed(failed);
        if (misses >= 5) { lost.hidden = false; }
      }).then(look);
    }, wait);
  }
  document.addEventListener("visibilitychange", look);

  // What is sent again from the same form is one message, so the next one needs its own token.
  function next(form) {
    form.elements.request_id.value = Array.from(crypto.getRandomValues(new Uint8Array(16)), function (byte) {
      return byte.toString(16).padStart(2, "0");
    }).join("");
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
    var fields = new URLSearchParams(new FormData(form));
    if (pressed) { fields.set("do", by.value); }
    Object.entries(have()).forEach(function (pair) { fields.set(pair[0], pair[1]); });
    form.dataset.busy = "yes";
    lost.hidden = true;
    refused.hidden = true;
    fetched(form.action, { method: "POST", body: fields }).then(function (news) {
      misses = 0;
      show(news, form.dataset.send || "talk");
      if (box && !news.dataset.refused) {
        // Words added while this was on its way stay.
        if (box.value === text) { box.value = ""; }
        next(form);
      }
      if (!box && document.activeElement === document.body) { say.focus(); }
    }).catch(function (failed) {
      missed(failed);
      if (failed.said) { return; }
      lost.hidden = false;
      working = Boolean(url); // it may have arrived: look until the console answers
    }).then(function () {
      delete form.dataset.busy;
      look();
    });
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
