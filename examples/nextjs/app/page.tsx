import { Room } from './Room';

export default function Page() {
  return (
    <main>
      <h1>gatecast + Next.js</h1>
      <p>Open this page in two tabs. Messages published to <code>room</code> — from a browser or from a server action — reach every subscriber.</p>
      <Room />
    </main>
  );
}
