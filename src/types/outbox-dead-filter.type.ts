/**
 * Какие DEAD выбрать (`deadLetters`, `requeueDead`, `deleteDead`). Условия
 * складываются через И. Пустой фильтр — отказ, а не «все»: разбор DEAD на
 * проде, где один пропущенный аргумент превращал бы «вернуть одно событие» в
 * «вернуть всё», — та самая ошибка, от которой ручной SQL не защищал. Все —
 * только явным `all: true`.
 */
export interface OutboxDeadFilter {
  readonly eventTypes?: readonly string[];
  readonly ids?: readonly string[];
  /** `created_at` ≥ этого момента. */
  readonly createdFrom?: Date;
  /** `created_at` < этого момента. */
  readonly createdBefore?: Date;
  /** Подстрока причины `last_error`. */
  readonly errorContains?: string;
  /** Все DEAD — только явно. */
  readonly all?: true;
}
