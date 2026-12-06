V191-H258-R44 | Deployment credential source isolation
基準：R43。此包僅修改憑證診斷與部署防護，不更改歷史績效或權威資料。

重要：MISSING 是 APP 未讀到憑證；程式無法自動產生或復原真實 Token。
先在 Streamlit Cloud → 正確 APP → Settings → Secrets 安全恢復原 GitHub Token，
並確認 PostgreSQL 等所有原有設定均已安全移轉。不要將憑證貼到聊天、GitHub 或此 ZIP。
GitHub 設定需在 TOML 最上層（第一個 [區段] 之前），例如下列僅為格式示意：
GITHUB_TOKEN = "YOUR_EXISTING_VALID_TOKEN"
GITHUB_REPO_OWNER = "cheng07021028"
GITHUB_REPO_NAME = "stock-app"
GITHUB_CODE_BRANCH = "main"
GITHUB_RUNTIME_DATA_BRANCH = "runtime-data"
不可將範例 Token 當真實值；若原 Token 已失效，請重新核發最小權限的有效 Token。

安裝：
1. 先確認 Cloud Secrets 完整保存，包括 PostgreSQL 設定。
2. 解壓縮本 ZIP 到 R43 專案根目錄，保留隱藏檔 .gitignore 與 .github 路徑。
3. 對 GitHub main 移除 .streamlit/secrets.toml 的追蹤（本 ZIP 不包含也不覆蓋此檔）。
   若使用 GitHub 網頁，可於確認安全移轉後在該檔頁面選 Delete file 並 commit。
   若使用本機 Git，執行 git rm --cached -- .streamlit/secrets.toml，保留本機檔案。
   將 R44 修改檔及移除追蹤一起提交 main，切勿 git add -f Secrets。
   .gitignore 對已追蹤檔案不生效；必須實際移除追蹤。
4. 再確認 Cloud Secrets 仍完整保存，Reboot APP。
5. 10｜推薦清單，左側「GitHub 權威唯讀診斷（不派工、不寫入）」：須取得有效憑證、兩個 HTTP 200。
6. 「重新載入權威資料」；確認權威 VERIFIED，筆數以目前 runtime-data 為準，不以1796筆快照為準。
7. 分別執行三項績效工作。即使授權通過，歷史證據不足仍會正常顯示 WARNING。

新 CI workflow 在 push/PR 檢查 main 是否追蹤 Secrets 路徑，只檢查路徑不讀內容。
若仍追蹤會報錯；要讓 PR 強制拒絕合併，需在 GitHub 設為必要檢查；不自動改 branch protection。
如 GitHub 歷史曾含真實 PostgreSQL 密碼，應更換密碼並更新雲端設定，刪除檔案不會清除歷史。
本次本機58項相關測試通過，使用合成憑證與模擬遠端；未變更實際 GitHub/Cloud Secrets，未部署。
