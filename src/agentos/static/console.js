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
