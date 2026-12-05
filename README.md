# TranslaCat Webtoon

웹툰 OCR·번역 작업, 페이지 순서와 재시도, 서명된 자산과 계정 삭제를 전용 서비스에서 관리합니다. 공개 입구의 Core 위임과 전용 OCR 경계를 사용합니다.

- 기술 스택 TypeScript · Fastify · MySQL · R2

## 로컬 실행

```sh
npm ci --ignore-scripts
npm run build
npm test
npm start
```

`schema.sql`을 웹툰 전용 카탈로그에 적용하고 `WEBTOON_DATABASE_URL`, `WEBTOON_PUBLIC_ORIGIN`, `WEBTOON_AI_ORIGIN`과 전용 인증·서명 키를 공급합니다. `WEBTOON_ASSET_DRIVER`로 파일 저장소를 선택합니다. 개발·검증에는 합성 데이터와 전용 자격을 사용합니다.

## 검증 상태

맥미니에서 공개 로그인, 다른 계정 차단, 서명 업로드·읽기, 로그아웃 후 접근 차단을 확인했습니다. 도쿄 운영 이전은 Linux amd64 12GB와 실제 공급자·저장소 검증을 통과한 뒤 진행합니다.

[TranslaCat 공통 문서](https://github.com/KrumiChan/CatPjt-TranslaCat-docs)

## 공개 입구 예제

deploy/edge에는 Core 세션과 웹툰 작업·서명 파일을 연결하는 NGINX 예제가 있습니다. 실행 환경에서 EDGE_CORE_ADDR, EDGE_WEBTOON_ADDR, EDGE_WEB_ORIGIN과 서로 다른 세션·게이트웨이 전용 키를 설정합니다.

    python deploy/edge/render_edge.py deploy/edge/nginx.generated.conf

렌더링한 설정은 비밀 값을 포함합니다. 설정을 비공개 경로에 두고 외부 HTTPS 입구와 연결하기 전에 격리 환경에서 구문과 접근 권한을 점검합니다.
