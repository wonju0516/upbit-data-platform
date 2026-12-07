import { StrictMode } from "react";
import { createRoot } from "react-dom/client";
// 글꼴은 앱에 넣어 둔다(외부 글꼴 서버를 부르지 않음). 브라우저는 화면에 쓰인 글자 조각만 받는다.
import "@fontsource-variable/noto-sans-kr";
import "@fontsource-variable/urbanist";
import App from "./App";
import "./tokens.css";
import "./styles.css";

createRoot(document.getElementById("root")!).render(
  <StrictMode>
    <App />
  </StrictMode>,
);
