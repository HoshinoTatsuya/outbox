/**
 * `String(значение)`, который не бросает. `String` бросает на объекте без
 * прототипа (`Object.create(null)`), на символе в шаблонной строке, на
 * `toString`/`Symbol.toPrimitive`, которые бросают сами, и на Proxy. Текст
 * отказа строится ВНУТРИ обработки отказа: бросок там обрывал бы путь, который
 * обязан завершиться (отметку события, журнал, код выхода). Запасной путь —
 * тег объекта, последний — константа.
 */
export const outboxValueText = (value: unknown): string => {
  try {
    return String(value);
  } catch {
    try {
      return Object.prototype.toString.call(value);
    } catch {
      return '[значение не приводится к строке]';
    }
  }
};
