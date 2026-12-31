function isStale(lastSeen: string) {
  return Date.now() - Date.parse(lastSeen) >= 24 * 60 * 60 * 1000
}

export default function RateWarning({ lastSeen }: { lastSeen: string | null }) {
  if (!lastSeen || !isStale(lastSeen)) return null
  return (
    <span
      className="inline-block shrink-0 whitespace-nowrap rounded bg-amber-100 px-1.5 py-0.5 font-sans text-[10px] font-semibold leading-4 text-amber-900"
      title="Last checked at least 24 hours ago. Verify the rate before shopping."
    >
      24h+ old
    </span>
  )
}
