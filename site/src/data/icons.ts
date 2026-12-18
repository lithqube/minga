// One hand-drawn 24px stroke set, so every icon on the site shares a weight. Each glyph names the thing it
// stands for in the copy next to it (antislop R-04); none is decorative.
export const icons = {
  /** Angle brackets: an API surface. */
  api: 'M8 6l-5 6 5 6m8-12 5 6-5 6M14 4l-4 16',
  /** Warning sign: a refusal that says why. */
  loud: 'M12 4v10m0 4v2M4 20h16L12 4z',
  /** Packed box: the release archive. */
  archive: 'M4 7l8-4 8 4v10l-8 4-8-4zM4 7l8 4 8-4M12 11v10',
  /** Two plugs held apart: no network path. */
  airgap: 'M3 12h5M16 12h5M8 7v10M16 7v10M11 12h.01M13 12h.01',
  /** A heartbeat trace: metrics and health. */
  pulse: 'M3 12h4l3-7 4 14 3-7h4',
  /** Padlock: transport security. */
  lock: 'M6 11h12v9H6zM9 11V8a3 3 0 0 1 6 0v3',
  /** Database cylinder: stored desired state. */
  state:
    'M4 6c0-1.7 3.6-3 8-3s8 1.3 8 3-3.6 3-8 3-8-1.3-8-3zm0 0v12c0 1.7 3.6 3 8 3s8-1.3 8-3V6M4 12c0 1.7 3.6 3 8 3s8-1.3 8-3',
  /** Document with a tick: an offline check before deploy. */
  validate: 'M6 3h9l4 4v14H6zM14 3v5h5M9 14l2 2 4-4',
  /** Chip: native code on the hot path. */
  chip: 'M7 7h10v10H7zM10 3v4M14 3v4M10 17v4M14 17v4M3 10h4M3 14h4M17 10h4M17 14h4',
  /** A small box with an antenna: a site with a flaky uplink. */
  edge: 'M4 14h16v6H4zM8 17h.01M12 14V9M9.5 6.5a3.5 3.5 0 0 1 5 0M7 4a7 7 0 0 1 10 0',
  /** A frame around code: sandboxed execution. */
  sandbox: 'M3 4h18v16H3zM9 9l-2 3 2 3M15 9l2 3-2 3',
} as const;

export type IconName = keyof typeof icons;
