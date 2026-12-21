import js from "@eslint/js"
import tseslint from "@typescript-eslint/eslint-plugin"

export default [
  {
    ignores: [
      "dist/",
      "examples/",
      "packaging_tests/",
      "src/wasm_bindgen_output/",
    ],
  },
  js.configs.recommended,
  ...tseslint.configs["flat/recommended"],
  {
    rules: {
      "@typescript-eslint/no-unused-vars": [
        "error",
        {
          argsIgnorePattern: "^_",
          varsIgnorePattern: "^_",
        },
      ],
    },
  },
]
