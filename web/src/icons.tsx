import type { ComponentChildren } from 'preact';

interface IconProps {
  class?: string;
}

function Svg({ class: cls, children }: { class?: string; children: ComponentChildren }) {
  return (
    <svg
      width="16"
      height="16"
      viewBox="0 0 24 24"
      fill="none"
      stroke="currentColor"
      stroke-width="2"
      stroke-linecap="round"
      stroke-linejoin="round"
      aria-hidden="true"
      class={cls}
    >
      {children}
    </svg>
  );
}

export const IconMinus = (p: IconProps) => <Svg class={p.class}><path d="M5 12h14" /></Svg>;
export const IconPlus = (p: IconProps) => <Svg class={p.class}><path d="M12 5v14M5 12h14" /></Svg>;
export const IconClose = (p: IconProps) => <Svg class={p.class}><path d="M18 6 6 18M6 6l12 12" /></Svg>;
export const IconHelp = (p: IconProps) => <Svg class={p.class}><circle cx="12" cy="12" r="9" /><path d="M9.5 9a2.5 2.5 0 1 1 4 2c-1.1.7-1.5 1-1.5 2.5M12 16h.01" /></Svg>;
export const IconStop = (p: IconProps) => <Svg class={p.class}><rect x="6" y="6" width="12" height="12" rx="2" /></Svg>;
export const IconArrowDown = (p: IconProps) => <Svg class={p.class}><path d="M12 5v14M19 12l-7 7-7-7" /></Svg>;
export const IconArrowRight = (p: IconProps) => <Svg class={p.class}><path d="M5 12h14M13 6l6 6-6 6" /></Svg>;
export const IconReply = (p: IconProps) => (
  <Svg class={p.class}>
    <polyline points="15 10 20 15 15 20" />
    <path d="M4 4v7a4 4 0 0 0 4 4h12" />
  </Svg>
);
export const IconVolumeOn = (p: IconProps) => (
  <Svg class={p.class}>
    <polygon points="11 5 6 9 2 9 2 15 6 15 11 19 11 5" />
    <path d="M15.54 8.46a5 5 0 0 1 0 7.07M19.07 4.93a10 10 0 0 1 0 14.14" />
  </Svg>
);
export const IconVolumeOff = (p: IconProps) => (
  <Svg class={p.class}>
    <polygon points="11 5 6 9 2 9 2 15 6 15 11 19 11 5" />
    <path d="m22 9-6 6M16 9l6 6" />
  </Svg>
);
export const IconFocus = (p: IconProps) => (
  <Svg class={p.class}>
    <path d="M4 8V6a2 2 0 0 1 2-2h2M16 4h2a2 2 0 0 1 2 2v2M20 16v2a2 2 0 0 1-2 2h-2M8 20H6a2 2 0 0 1-2-2v-2" />
  </Svg>
);
export const IconDownload = (p: IconProps) => (
  <Svg class={p.class}>
    <path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4M7 10l5 5 5-5M12 15V3" />
  </Svg>
);
export const IconPanelRight = (p: IconProps) => (
  <Svg class={p.class}>
    <rect x="3" y="3" width="18" height="18" rx="2" />
    <path d="M15 3v18" />
  </Svg>
);
export const IconSun = (p: IconProps) => (
  <Svg class={p.class}>
    <circle cx="12" cy="12" r="4" />
    <path d="M12 2v2M12 20v2M4.93 4.93l1.41 1.41M17.66 17.66l1.41 1.41M2 12h2M20 12h2M6.34 17.66l-1.41 1.41M19.07 4.93l-1.41 1.41" />
  </Svg>
);
export const IconMoon = (p: IconProps) => (
  <Svg class={p.class}>
    <path d="M21 12.79A9 9 0 1 1 11.21 3 7 7 0 0 0 21 12.79z" />
  </Svg>
);
export const IconAlert = (p: IconProps) => (
  <Svg class={p.class}>
    <path d="M10.29 3.86 1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0z" />
    <path d="M12 9v4M12 17h.01" />
  </Svg>
);
export const IconUserSwitch = (p: IconProps) => (
  <Svg class={p.class}>
    <path d="M16 21v-2a4 4 0 0 0-4-4H6a4 4 0 0 0-4 4v2" />
    <circle cx="9" cy="7" r="4" />
    <path d="m19 8 3 3-3 3M22 11h-7" />
  </Svg>
);
export const IconPlay = (p: IconProps) => (
  <Svg class={p.class}>
    <polygon points="6 4 20 12 6 20 6 4" />
  </Svg>
);
export const IconSliders = (p: IconProps) => (
  <Svg class={p.class}>
    <line x1="4" y1="6" x2="20" y2="6" />
    <line x1="4" y1="12" x2="20" y2="12" />
    <line x1="4" y1="18" x2="20" y2="18" />
    <circle cx="9" cy="6" r="2" />
    <circle cx="15" cy="12" r="2" />
    <circle cx="11" cy="18" r="2" />
  </Svg>
);
export const IconRefresh = (p: IconProps) => (
  <Svg class={p.class}>
    <path d="M21 12a9 9 0 1 1-2.64-6.36" />
    <polyline points="21 3 21 9 15 9" />
  </Svg>
);
export const IconFlag = (p: IconProps) => (
  <Svg class={p.class}>
    <path d="M4 22V4" />
    <path d="M4 15s1-1 4-1 5 2 8 2 4-1 4-1V3s-1 1-4 1-5-2-8-2-4 1-4 1" />
  </Svg>
);
export const IconCheck = (p: IconProps) => (
  <Svg class={p.class}>
    <polyline points="20 6 9 17 4 12" />
  </Svg>
);
export const IconShare = (p: IconProps) => (
  <Svg class={p.class}>
    <path d="M4 12v8a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2v-8" />
    <polyline points="16 6 12 2 8 6" />
    <line x1="12" y1="2" x2="12" y2="15" />
  </Svg>
);
export const IconCopy = (p: IconProps) => (
  <Svg class={p.class}>
    <rect x="9" y="9" width="13" height="13" rx="2" />
    <path d="M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1" />
  </Svg>
);
export const IconKey = (p: IconProps) => (
  <Svg class={p.class}>
    <circle cx="7.5" cy="15.5" r="5.5" />
    <path d="m21 2-9.6 9.6" />
    <path d="m15.5 7.5 3 3L22 7l-3-3" />
  </Svg>
);
export const IconTrash = (p: IconProps) => (
  <Svg class={p.class}>
    <polyline points="3 6 5 6 21 6" />
    <path d="M19 6v14a2 2 0 0 1-2 2H7a2 2 0 0 1-2-2V6" />
    <path d="M8 6V4a2 2 0 0 1 2-2h4a2 2 0 0 1 2 2v2" />
  </Svg>
);
export const IconInfo = (p: IconProps) => (
  <Svg class={p.class}>
    <circle cx="12" cy="12" r="10" />
    <path d="M12 16v-4" />
    <path d="M12 8h.01" />
  </Svg>
);
export const IconWaves = (p: IconProps) => (
  <Svg class={p.class}>
    <path d="M2 12h2" />
    <path d="M6 8v8" />
    <path d="M10 5v14" />
    <path d="M14 9v6" />
    <path d="M18 7v10" />
    <path d="M22 12h-1" />
  </Svg>
);
export const IconMic = (p: IconProps) => (
  <Svg class={p.class}>
    <rect x="9" y="2" width="6" height="12" rx="3" />
    <path d="M5 10v2a7 7 0 0 0 14 0v-2" />
    <line x1="12" y1="19" x2="12" y2="22" />
  </Svg>
);
export const IconSpeaker = (p: IconProps) => (
  <Svg class={p.class}>
    <polygon points="11 5 6 9 2 9 2 15 6 15 11 19 11 5" />
    <path d="M15.54 8.46a5 5 0 0 1 0 7.07" />
    <path d="M19.07 4.93a10 10 0 0 1 0 14.14" />
  </Svg>
);
export const IconFileAudio = (p: IconProps) => (
  <Svg class={p.class}>
    <path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z" />
    <polyline points="14 2 14 8 20 8" />
    <path d="M10 15v-2" />
    <path d="M14 17v-6" />
  </Svg>
);
export const IconSettings = (p: IconProps) => (
  <Svg class={p.class}>
    <circle cx="12" cy="12" r="3" />
    <path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 1 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 1 1-4 0v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 1 1 0-4h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 1 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9c.26.6.85 1 1.51 1H21a2 2 0 1 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z" />
  </Svg>
);
export const IconArrowUp = (p: IconProps) => (
  <Svg class={p.class}>
    <path d="M12 19V5" />
    <path d="m5 12 7-7 7 7" />
  </Svg>
);
export const IconChevronDown = (p: IconProps) => (
  <Svg class={p.class}>
    <polyline points="6 9 12 15 18 9" />
  </Svg>
);
