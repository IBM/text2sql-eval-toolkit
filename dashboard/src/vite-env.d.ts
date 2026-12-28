/// <reference types="vite/client" />

// Without this, TypeScript cannot resolve asset imports such as
// `import logo from "../assets/logo.png"`, which the app relies on.

/** True in the build made by `npm run build:static`. Read it as `STATIC_SITE`. */
declare const __STATIC_SITE__: boolean;
