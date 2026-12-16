import { useState } from "react"
import { useQuery } from "@tanstack/react-query"
import { useNavigate } from "@tanstack/react-router"
import {
  Command,
  CommandDialog,
  CommandEmpty,
  CommandGroup,
  CommandInput,
  CommandItem,
  CommandList,
} from "@/components/ui/command"
import { fetchSpokes } from "@/api/queries"

export function SpokeCommand({
  open,
  onOpenChange,
}: {
  open: boolean
  onOpenChange: (open: boolean) => void
}) {
  const [query, setQuery] = useState("")
  const navigate = useNavigate()
  const trimmed = query.trim()

  const results = useQuery({
    queryKey: ["spoke-search", trimmed],
    queryFn: () => fetchSpokes({ filter: "all", q: trimmed, zone: "", limit: 8, offset: 0 }),
    enabled: open && trimmed.length > 0,
    staleTime: 5_000,
  })

  const rows = trimmed.length > 2 ? (results.data?.rows ?? []) : []

  const handleOpenChange = (next: boolean) => {
    if (!next) setQuery("")
    onOpenChange(next)
  }

  return (
    <CommandDialog
      open={open}
      onOpenChange={handleOpenChange}
      title="Find a spoke"
      description="Search by spoke id, zone or tag"
      className="max-w-lg rounded-none border border-[#1E2624] bg-[#111615] p-0"
    >
      <Command className="rounded-none! bg-transparent p-0">
      <CommandInput
        value={query}
        onValueChange={setQuery}
        placeholder="spoke id, zone or tag"
        aria-label="Find a spoke"
      />
      <CommandList className="max-h-80">
        {trimmed.length === 0 && (
          <div className="px-3 py-6 text-center text-xs text-[#7F8B87]">
            Type a spoke id, zone or tag. Enter opens the first match.
          </div>
        )}
        {trimmed.length > 0 && rows.length === 0 && (
          <CommandEmpty className="py-4 text-xs text-[#7F8B87]">
            {results.isFetching ? "Searching…" : "No matching spokes"}
          </CommandEmpty>
        )}
        {rows.length > 0 && (
          <CommandGroup key="spokes" heading="Spokes" className="text-xs text-[#7F8B87]">
            {rows.map((row) => (
              <CommandItem
                key={row.id}
                value={row.id + " " + row.zone + " " + row.tags.join(" ")}
                onSelect={() => {
                  handleOpenChange(false)
                  void navigate({ to: "/spokes/$spokeId", params: { spokeId: row.id } })
                }}
                className="font-mono text-xs"
              >
                <span className="text-[#8BF0C4]">{row.id}</span>
                <span className="text-[#7F8B87]">{row.zone}</span>
              </CommandItem>
            ))}
          </CommandGroup>
        )}
        {trimmed.length > 0 && (
          <CommandGroup key="search" heading="Search" className="text-xs text-[#7F8B87]">
            <CommandItem
              value={"search " + trimmed}
              onSelect={() => {
                handleOpenChange(false)
                void navigate({
                  to: "/spokes",
                  search: { filter: "all", q: trimmed, zone: "", offset: 0 },
                })
              }}
              className="text-xs"
            >
              Search all spokes for “{trimmed}”
            </CommandItem>
          </CommandGroup>
        )}
      </CommandList>
      </Command>
    </CommandDialog>
  )
}
