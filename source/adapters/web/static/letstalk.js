// Shared by every page of Let'sTalk: the light/dark theme. Load it in <head>,
// after the stylesheet, so the theme is set before the first paint:
//   <link rel="stylesheet" href="/static/letstalk.css">
//   <script src="/static/letstalk.js"></script>

// ---- theme: before the first paint, so the page never flashes the wrong one ----
(function () {
  let saved = null;
  try { saved = localStorage.getItem('letstalk-tema'); } catch (e) { /* private mode */ }
  const dark = saved ? saved === 'oscuro'
    : window.matchMedia('(prefers-color-scheme: dark)').matches;
  document.documentElement.classList.toggle('dark', dark);
})();

// ---- the theme button (#theme-toggle, with its icon #theme-icon) ----
document.addEventListener('DOMContentLoaded', () => {
  const root = document.documentElement;
  const button = document.getElementById('theme-toggle');
  const icon = document.getElementById('theme-icon');
  if (!button || !icon) return;
  function show() {
    const dark = root.classList.contains('dark');
    icon.textContent = dark ? 'light_mode' : 'dark_mode';
    button.setAttribute('aria-label', dark ? 'Cambiar a modo claro' : 'Cambiar a modo oscuro');
  }
  button.addEventListener('click', () => {
    const dark = root.classList.toggle('dark');
    try { localStorage.setItem('letstalk-tema', dark ? 'oscuro' : 'claro'); } catch (e) { /* private mode */ }
    show();
  });
  show();
});
