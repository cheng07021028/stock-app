H259-R6｜R5 → R6 差異更新
第17頁中央派送：到期、選擇性補跑、官方因子、核心及全模組、例行補送共用憑證預檢。人工最多三次本機讀取；自動一次；最多一個派送呼叫。缺憑證不派送，不建立永久佇列，不記錄 Token。保留獨立14項原入口與全部業務條件。
先確認目前 R5；覆蓋兩個程式檔及 manifest，提交 GitHub main，Reboot。Cloud Secrets 缺失仍須管理者恢復。已確認 .gitignore 存在，但已追蹤的 .streamlit/secrets.toml 不會自動移除。確認原有 PostgreSQL 設定已安全移轉 Cloud Secrets 後，git rm --cached -- .streamlit/secrets.toml，再提交。不得把 Token 寫入 repo。
未修改權威、排程設定或遠端資料。未進行正式雲端派工測試。
