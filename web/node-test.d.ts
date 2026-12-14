declare module 'node:test' {
  export interface MockTimers {
    enable(options?: { apis?: readonly ('setTimeout' | 'setInterval' | 'setImmediate' | 'Date')[]; now?: number | Date }): void;
    tick(milliseconds?: number): void;
    reset(): void;
  }
  export interface TestContext {
    after(fn: () => void | Promise<void>): void;
    mock: {
      timers: MockTimers;
    };
  }
  export function describe(name: string, fn: () => void | Promise<void>): void;
  export function test(name: string, fn: (t: TestContext) => void | Promise<void>): void;
  export default test;
}

declare module 'node:assert/strict' {
  export function ok(value: unknown, message?: string): asserts value;
  export function equal<T>(actual: unknown, expected: T, message?: string): asserts actual is T;
  export function notEqual(actual: unknown, expected: unknown, message?: string): void;
  export function deepEqual<T>(actual: unknown, expected: T, message?: string): asserts actual is T;
  export function match(value: string, regExp: RegExp, message?: string): void;
  export function rejects(fn: (() => Promise<unknown>) | Promise<unknown>, error?: RegExp | Function, message?: string): Promise<void>;
  export function doesNotThrow(fn: () => unknown, message?: string): void;
  const assert: {
    ok: typeof ok;
    equal: typeof equal;
    notEqual: typeof notEqual;
    deepEqual: typeof deepEqual;
    match: typeof match;
    rejects: typeof rejects;
    doesNotThrow: typeof doesNotThrow;
  };
  export default assert;
}
