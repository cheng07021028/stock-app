H259-R8-H1 | Weekend quote wait classification
基準：H259-R8，manifest Git blob b3c08176aa356c614b3b253143db17843d35d9b0。
覆蓋同名必要檔案，提交 main，重啟 APP。不要覆蓋或刪除 runtime-data。
只修正星期六／日當天新增推薦、來源為獨立核實的最近完成交易日官方收盤行情的誤分類。保留價格、原始日期、來源、推薦基準價及所有安全拒絕規則。CSV 保留 fail（未更新合計）並新增 actual_failure（未更新扣除等待交易）。樣本不足、未封存、真正過期行情仍保留原警示，不更改自動排程或正式買進權限。
專項測試：21 passed；183/183 manifest 檔案 SHA256 與 Git blob 驗證。測試以合成12筆資料重現故障，未執行正式雲端驗收。
