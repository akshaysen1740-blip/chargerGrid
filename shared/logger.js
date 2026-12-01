// Tiny logger. `npm run dev` already prefixes each line with the service name.
const time = () => new Date().toISOString().slice(11, 19);

export function createLogger(scope) {
  return {
    info: (...args) => console.log(`${time()} ${scope} |`, ...args),
    warn: (...args) => console.warn(`${time()} ${scope} | WARN`, ...args),
    error: (...args) => console.error(`${time()} ${scope} | ERROR`, ...args),
  };
}
