import type { BreadcrumbItem } from "../urlState";

interface BreadcrumbsProps {
  items: BreadcrumbItem[];
  onNavigate: (path: string) => void;
}

export function Breadcrumbs({ items, onNavigate }: BreadcrumbsProps) {
  if (items.length === 0) return null;
  return (
    <nav aria-label="Breadcrumb" className="mb-5 flex flex-wrap items-center gap-1.5 text-xs text-slate-400">
      {items.map((item, idx) => {
        const isLast = idx === items.length - 1;
        return (
          <span key={`${item.label}-${idx}`} className="flex items-center gap-1.5">
            {idx > 0 && <span className="text-slate-600">/</span>}
            {item.path && !isLast ? (
              <button
                type="button"
                onClick={() => onNavigate(item.path!)}
                className="text-slate-300 transition hover:text-indigo-300 hover:underline"
              >
                {item.label}
              </button>
            ) : (
              <span className={isLast ? "font-medium text-white" : "text-slate-400"}>{item.label}</span>
            )}
          </span>
        );
      })}
    </nav>
  );
}
