import { useEffect, useState } from "react";

const API_URL = "http://127.0.0.1:8000/api/v1/passports";

export default function App() {
  const [passports, setPassports] = useState([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");

  useEffect(() => {
    const controller = new AbortController();

    async function loadPassports() {
      try {
        const response = await fetch(API_URL, {
          signal: controller.signal,
        });

        if (!response.ok) {
          throw new Error(`Request failed with status ${response.status}`);
        }

        const data = await response.json();
        setPassports(Array.isArray(data) ? data : data.items ?? []);
      } catch (requestError) {
        if (requestError.name !== "AbortError") {
          setError(requestError.message || "Unable to load battery passports.");
        }
      } finally {
        if (!controller.signal.aborted) {
          setLoading(false);
        }
      }
    }

    loadPassports();
    return () => controller.abort();
  }, []);

  return (
    <main className="min-h-screen bg-slate-100 px-4 py-10 sm:px-8">
      <section className="mx-auto max-w-6xl">
        <div className="mb-6">
          <p className="text-sm font-semibold uppercase tracking-wider text-emerald-700">
            EU Battery Passport
          </p>
          <h1 className="mt-1 text-3xl font-bold text-slate-900">
            Draft Passports
          </h1>
        </div>

        <div className="overflow-hidden rounded-xl border border-slate-200 bg-white shadow-sm">
          {loading && (
            <div className="p-10 text-center text-slate-500">
              Loading battery passports…
            </div>
          )}

          {error && (
            <div className="m-6 rounded-lg bg-red-50 p-4 text-sm text-red-700">
              {error}
            </div>
          )}

          {!loading && !error && passports.length === 0 && (
            <div className="p-10 text-center text-slate-500">
              No draft passports found.
            </div>
          )}

          {!loading && !error && passports.length > 0 && (
            <div className="overflow-x-auto">
              <table className="min-w-full divide-y divide-slate-200">
                <thead className="bg-slate-50">
                  <tr>
                    {[
                      "Battery Model",
                      "Manufacturer",
                      "Lifecycle Status",
                      "Serial Number",
                    ].map((heading) => (
                      <th
                        key={heading}
                        className="px-6 py-4 text-left text-xs font-semibold uppercase tracking-wider text-slate-600"
                      >
                        {heading}
                      </th>
                    ))}
                  </tr>
                </thead>

                <tbody className="divide-y divide-slate-100">
                  {passports.map((passport) => (
                    <tr
                      key={passport.id ?? passport.unique_battery_identifier}
                      className="transition hover:bg-slate-50"
                    >
                      <td className="whitespace-nowrap px-6 py-4 font-medium text-slate-900">
                        {passport.battery_model}
                      </td>
                      <td className="whitespace-nowrap px-6 py-4 text-slate-600">
                        {passport.responsible_organisation}
                      </td>
                      <td className="whitespace-nowrap px-6 py-4">
                        <span className="rounded-full bg-emerald-50 px-3 py-1 text-xs font-medium text-emerald-700">
                          {passport.lifecycle_status}
                        </span>
                      </td>
                      <td className="whitespace-nowrap px-6 py-4 font-mono text-sm text-slate-600">
                        {passport.serial_number}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </div>
      </section>
    </main>
  );
}