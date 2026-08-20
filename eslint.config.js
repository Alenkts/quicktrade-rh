import globals from "globals";

export default [
  {
    ignores: ["dist/**", "node_modules/**", "data/**", "src/core/**"],
  },
  {
    files: ["src/server.mjs", "src/tradingview/**/*.js", "src/operator/**/*.js"],
    languageOptions: {
      ecmaVersion: "latest",
      sourceType: "module",
      globals: globals.node,
    },
    rules: {
      "no-unused-vars": "warn",
      "no-undef": "error",
    },
  },
  {
    files: ["src/ui/app.js"],
    languageOptions: {
      ecmaVersion: "latest",
      sourceType: "script",
      globals: globals.browser,
    },
    rules: {
      "no-unused-vars": "warn",
      "no-undef": "error",
    },
  },
];
