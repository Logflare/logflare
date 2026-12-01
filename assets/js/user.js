import $ from "jquery"
import {activateClipboardForSelector} from "./utils"

export const initEditPage = () => {
  activateClipboardForSelector(`#copy-path`)
  $("#copy-path").tooltip()
  initManageAccessToggle()
}

const initManageAccessToggle = () => {
  document.querySelectorAll("[data-manage-access-toggle]").forEach((checkbox) => {
    const blocks = checkbox.form.querySelectorAll("[data-manage-access-show]")
    const update = () => {
      blocks.forEach((block) => {
        const shownWhenOptedOut = block.dataset.manageAccessShow === "opted-out"
        block.classList.toggle("d-none", checkbox.checked !== shownWhenOptedOut)
      })
    }
    checkbox.addEventListener("change", update)
    update()
  })
}
