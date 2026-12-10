import * as esbuild from "esbuild";
import { readFile } from "node:fs/promises";
import * as path from "path";
import { copy } from "esbuild-plugin-copy";
import postcss from "postcss";
import autoprefixer from "autoprefixer";
import tailwindcss from "tailwindcss";
import { globSync } from "glob";
const watch = process.argv[2] ? true : false;

if (watch) {
  console.log("[ESBUILD] Initiating watch mode...");
}

let externalizeCssImages = {
  name: "ext-css-img",
  setup(build) {
    // Intercept import paths called "env" so esbuild doesn't attempt
    // to map them to a file system location. Tag them with the "env-ns"
    // namespace to reserve them for this plugin.
    build.onResolve({ filter: /\.png$/ }, (args) => {
      return {
        path: args.path,
        external: true,
      };
    });
  },
};

let copyStatic = copy({
  // this is equal to process.cwd(), which means we use cwd path as base path to resolve `to` path
  // if not specified, this plugin uses ESBuild.build outdir/outfile options as base path.
  resolveFrom: path.dirname("."),
  once: true,
  assets: [
    {
      from: ["./static/**/*"],
      to: ["../priv/static"],
    },
  ],
});

const cssProcessor = postcss([autoprefixer, tailwindcss]);
const postcssPlugin = {
  name: "postcss",
  setup(build) {
    build.onLoad({ filter: /\.css$/ }, async ({ path: file }) => {
      const source = await readFile(file, "utf8");
      const { css, messages } = await cssProcessor.process(source, {
        from: file,
        map: { inline: true },
      });
      const directories = messages.filter(({ type }) => type === "dir-dependency");

      return {
        loader: "css",
        contents: css,
        resolveDir: path.dirname(file),
        watchFiles: [
          ...messages.filter(({ type }) => type === "dependency").map(({ file }) => file),
          ...directories.flatMap(({ dir, glob }) => globSync(glob, { cwd: dir, absolute: true })),
        ],
        watchDirs: directories.flatMap(({ dir }) => globSync("**/", { cwd: dir, absolute: true })),
      };
    });
  },
};

const options = {
  logLevel: "info",
  entryPoints: ["js/app.js", "js/source.js"],
  bundle: true,
  minify: watch ? false : true,
  sourcemap: true,
  loader: { ".svg": "file", ".png": "file" },
  outdir: "../priv/static/js",
  plugins: [postcssPlugin, externalizeCssImages, copyStatic],
  jsx: "automatic",
  treeShaking: watch ? false : true,
  nodePaths: ["node_modules"],
  color: true,
};
if (watch) {
  let ctx = await esbuild.context(options);
  await ctx.watch();
} else {
  await esbuild.build(options);
}
