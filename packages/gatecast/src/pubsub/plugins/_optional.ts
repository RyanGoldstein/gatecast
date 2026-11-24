/**
 * Load an optional peer dependency.
 *
 * The specifier is a variable on purpose: it keeps TypeScript from demanding the
 * package's types at build time, so gatecast can offer a transport for Kafka
 * without every consumer installing `kafkajs`. The trade is that these modules are
 * untyped here, which is why each plugin declares the narrow structural interface
 * it actually uses rather than pretending to know the whole client surface.
 */
export async function optionalImport<T>(name: string, usedBy: string): Promise<T> {
  try {
    return (await import(name)) as T;
  } catch (err) {
    throw new Error(
      `The "${usedBy}" pub-sub transport requires the optional peer dependency "${name}". ` +
        `Install it in the consuming application: npm install ${name}. ` +
        `Original error: ${err instanceof Error ? err.message : String(err)}`,
    );
  }
}
