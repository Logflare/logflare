module.exports = {
  content: [
    "./js/**/*.{js,jsx,ts,tsx}",
    "../lib/logflare_web/*.{eex,leex,heex,ex}",
    "../lib/logflare_web/**/*.{eex,leex,heex,ex}",
  ],
  theme: {
    extend: {
      backgroundImage: {
        "marketing-hero": "url('/images/marketing/homepage/bgDesktopTop-4x.png')",
      },
      maxWidth: {
        form: "400px",
      },
      colors: {
        "brand-black": "#161616",
        "brand-gray": "#9a9a9a",
        "brand-light-black": "#1d1d1d",
        "brand-green": "#5eeb8f",
        "brand-yellow": "#fff86c",
        "json-tree-key": "#6286db",
        "json-tree-string": "#63ff99",
        "json-tree-number": "#c7a1ff",
        "json-tree-boolean": "#fff86c",
        "json-tree-null": "#eec97d",
        "json-tree-label": "#9ca3af",
        "dashboard-grey": "#1d1d1d",
      },
    },
  },
  plugins: [],
  prefix: "tw-",
  // Keep utilities above Bootstrap and the custom application styles.
  important: true,
  // TODO: remove once bootstrap removed (?)
  corePlugins: {
    preflight: false,
  },
};
