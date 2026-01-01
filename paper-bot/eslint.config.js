import js from "@eslint/js";
import globals from "globals";
import { defineConfig } from "eslint/config";

export default defineConfig([
  // 1. Спочатку застосовуємо рекомендовані правила
  // Це замінює ваш 'extends' і 'plugins'
  js.configs.recommended,

  // 2. Тепер додаємо вашу кастомізацію
  {
    files: ["**/*.{js,mjs,cjs}"],

    languageOptions: {
      // 3. Вказуємо версію (замість env.es2021)
      ecmaVersion: "latest",

      // 4. Об'єднуємо ВСІ глобальні змінні тут
      globals: {
        ...globals.node, // Додає 'process', 'require' тощо.
      },
    },

    // 'env' ключ більше не потрібен, оскільки все в 'languageOptions'
  },
]);
