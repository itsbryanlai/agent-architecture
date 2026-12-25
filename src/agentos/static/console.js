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

// The menu on a phone opens by its address (#menu). While it covers the page, the page behind
// it takes no focus, and Escape closes it.
(function () {
  var menu = document.getElementById("menu");
  var opener = document.querySelector("a.menu");
  if (!menu || !opener) { return; }
  var phone = window.matchMedia("(max-width: 699px)");
  var behind = document.querySelectorAll(".stage, .skip");
  var open = false;
  function update() {
    var now = phone.matches && window.location.hash === "#menu";
    if (now === open) { return; }
    open = now;
    behind.forEach(function (part) { part.inert = open; });
    (open ? menu.querySelector("nav a") : opener).focus();
  }
  window.addEventListener("hashchange", update);
  phone.addEventListener("change", update);
  document.addEventListener("keydown", function (event) {
    if (open && event.key === "Escape") { window.location.hash = "main"; }
  });
  update();
})();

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
