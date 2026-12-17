import js from '@eslint/js'
import reactCompiler from 'eslint-plugin-react-compiler'
import reactHooks from 'eslint-plugin-react-hooks'
import globals from 'globals'
import tseslint from 'typescript-eslint'

export default tseslint.config(
  { ignores: ['dist', 'playwright-report', 'test-results', 'eslint.config.js'] },
  js.configs.recommended,
  ...tseslint.configs.recommendedTypeChecked,
  {
    languageOptions: {
      ecmaVersion: 2022,
      globals: { ...globals.browser, ...globals.node },
      parserOptions: { projectService: true, tsconfigRootDir: import.meta.dirname },
    },
    plugins: { 'react-hooks': reactHooks, 'react-compiler': reactCompiler },
    rules: {
      ...reactHooks.configs.recommended.rules,
      'react-hooks/exhaustive-deps': 'error',
      'react-compiler/react-compiler': 'error',
      '@typescript-eslint/no-floating-promises': 'error',
      '@typescript-eslint/no-misused-promises': 'error',
      'no-restricted-syntax': [
        'error',
        {
          selector: "CallExpression[callee.name='useEffect'] > ArrowFunctionExpression > BlockStatement > ExpressionStatement > CallExpression[callee.name=/^(fetch|set[A-Z].*)$/]",
          message: 'Effects may not fetch, mutate TanStack Query, or copy values into state.',
        },
      ],
    },
  },
  {
    files: ['src/routes/**/*.tsx'],
    rules: {
      'no-restricted-syntax': [
        'error',
        {
          selector: "CallExpression[callee.name='useEffect'] > ArrowFunctionExpression > BlockStatement > ExpressionStatement > CallExpression[callee.name=/^(fetch|set[A-Z].*)$/]",
          message: 'Effects may not fetch, mutate TanStack Query, or copy values into state.',
        },
        {
          selector: "JSXOpeningElement[name.name='p']",
          message: 'Route surfaces must use the shared UI-kit state and typography components instead of raw paragraphs.',
        },
        {
          selector: "JSXOpeningElement[name.name=/^(LoaderCircle|Loader|Spinner)$/]",
          message: 'Route loading states must use the shape-preserving shared LoadingState component.',
        },
      ],
    },
  },
)
