export async function applyToAllLogTimestamps(formatter) {
  const timestamps = document.querySelectorAll(".log-datestamp");
  for (let time of timestamps) {
    const timestampMs = time.getAttribute("data-timestamp");
    const datetime = formatter(timestampMs);
    if (datetime !== undefined) {
      time.textContent = datetime;
    }
  }
}
