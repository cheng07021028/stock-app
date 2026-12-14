H259-R10.1 | Page08 PyArrow display hotfix
適用：已部署 H259-R10 的版本。唯一 production 覆蓋檔 godpick_h259r9_learning_center.py。
若尚未安裝 R10，先安裝 R10；若已更新其他版本，先比對再覆蓋。不要覆蓋任何歷史資料、權重、Secrets 或排程設定。
1. 確認其他操作已完成，備份 GitHub main 根目錄既有 godpick_h259r9_learning_center.py。
2. 解壓 ZIP，只覆蓋同名 production 檔，Commit changes；Streamlit Reboot app。
3. 開啟 08 股神推薦紀錄，確認 H259-R10.1。先確認並暫停重疊排程，勾選維護確認；執行 08 深入檢查（不寫模型，原權威修復可能同步本機），再按需執行完整學習。驗證 H82/H89 凍結原因、0 筆與缺值可正常顯示，下載 H259R101_AI_Learning_Diag.json；完成後恢復排程。
修正：H82 list 與 H89 string 凍結原因統一顯示為文字；7 處表格呼叫共用型別明確的 DataFrame（樣本表 helper 使用兩次）。保留數值、布林、缺值區別，異質欄位只在顯示層轉文字；若仍遇 PyArrow 序列化例外，顯示警告與 JSON 明細，保留回執及下載。不隱藏其他類型例外。
驗證：Python 語法通過；102 項針對性測試通過、1 項跳過（本機無 PyArrow/Streamlit，無法安裝，真實 Arrow 轉換測試保留供正式環境執行）。使用模擬 UI 與模擬 ArrowInvalid 檢查回退，並非真實雲端測試。未部署。模型重建、樣本門檻、永久保存、WARNING 判定及權威紀錄均未修改；不保證樣本非零。
