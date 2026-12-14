H259-R9 | Page08 AI 績效回饋與每日學習獨立執行中心
基準：stock-app-main (2)(2).zip
原始 SHA256：fef198f8573e38eb3207bce8e03865e0643181fac0da0b41ea58621ff5f0800c
部署：先備份原檔，解壓縮覆蓋 GitHub main 相同相對路徑，提交後重新啟動 Streamlit。
勿覆蓋 runtime-data、Secrets、JSON、排程設定；本包未含上述資料。
08 模組上方新增獨立執行中心。先確認其他模組更新與 GitHub Actions 無執行中工作，暫停會重疊之排程；再勾選維護確認，逐項執行 01–06。07 可不暫停執行（唯讀）。完成後可一鍵完整執行並下載診斷 JSON；恢復暫停的排程，再於17驗證正常排程。
完整執行直接呼叫既有 task_feedback_learning(h258r21_full_scope=True)，例行排程原選項不變。分項重建共用原核心。08 操作不寫入17排程完成紀錄，不觸發07推薦。獨立執行結果存本瀏覽工作階段；Reboot 前請下載 JSON。
績效回饋快取按原中央標準本機保存；每日學習、H83、H82、H89 按原嚴格 GitHub 永久保存。07 額外核對四份模型/新聞遠端資料與遠端狀態 Hash、本機一致性；不代表本日排程成功。
WARNING 仍保留，樣本門檻不降低。H82/H89 存檔成功不代表模型成熟或啟用。
本機鎖不跨 GitHub Actions 主機；不得與遠端或其他學習寫入同時執行。未實際連接正式 GitHub runtime-data、Streamlit 或行情來源，正式環境驗收待執行。
測試：7 個 production Python 檔語法編譯成功；以下 76 項 pytest 通過（模擬／回歸）。
PYTHONPATH=. pytest -q tests/test_h259r9_learning_center.py tests/test_h259_r7_learning.py tests/test_h258r21_full_scope.py tests/test_h259_r8_completion.py
