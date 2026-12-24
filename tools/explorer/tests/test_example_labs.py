"""회차 예제의 '몇 장 · 몇 번째 실습' 표기가 실제 예제 이름과 맞는지 검사해요."""
import json
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[3]
HTML = (ROOT / "tools/explorer/app/static/index.html").read_text()

SESSION03_LABS = {
    "3회차 · 기록 시각과 commit 시각 · commit 전에는 보이지 않음": "17장 · 실습 1",
    "3회차 · Bronze refunds 최근 commit · 추가 행·파일·checkpoint ID": "18장 · 실습 2",
    "3회차 · commit 간격 · 시간과 checkpoint ID 차이": "18장 · 실습 3",
    "3회차 · 세 테이블 commit 수 · 데이터 commit과 빈 commit": "18장 · 실습 4",
    "3회차 · 현재 데이터 파일 · 테이블별 파일 수·행 수·크기": "18장 · 실습 5",
    "3회차 · 철회 사례 commit 추적 · 행 → 파일 → snapshot → checkpoint": "19장 · 실습 6",
    "3회차 · 세 사례 구간별 지연 · 원천 → Debezium → Kafka → Flink → commit": "20장 · 실습 7",
    "3회차 · 새 사례 구간별 지연 · demo.sh가 만든 s03- 키": "20장 · 실습 8",
}

SESSION04_LABS = {
    "4회차 · Bronze 이력과 Silver 현재 상태 · 테이블별 행 수와 키 수": "14장 · 실습 1",
    "4회차 · 철회 사례 한 키 · Bronze 버전 셋과 Silver 한 행": "15장 · 실습 2",
    "4회차 · 키별 최신 버전 고르기 · LSN 다음 offset": "15장 · 실습 3",
    "4회차 · 재전달 가상 입력 · offset 순서와 LSN 순서": "16장 · 실습 4",
    "4회차 · MERGE 미리보기 · 키별 insert·update·unchanged": "17장 · 실습 5",
    "4회차 · Silver 점검 · 키당 한 행과 다음 MERGE가 바꿀 키": "17장 · 실습 6",
    "4회차 · Silver MERGE commit 이력 · 다시 돌려도 행은 그대로": "18장 · 실습 7",
    "4회차 · demo.sh 사례 · s04- 키의 버전과 Silver 행": "19장 · 실습 8",
}

SESSION05_LABS = {
    "5회차 · 층별 행 수 · Silver 현재 상태·Silver core·Gold": "15장 · 실습 1",
    "5회차 · 층별 마지막 갱신 · Bronze·Silver·Gold commit 시각": "15장 · 실습 2",
    "5회차 · 철회·정정 사례 추적 · Silver 현재 상태 → Silver core → Gold": "16장 · 실습 3",
    "5회차 · Gold 다시 계산 · Silver 현재 상태로 대조": "17장 · 실습 4",
    "5회차 · Gold 빌드 이력 · dbt 실행마다 새 snapshot": "17장 · 실습 5",
    "5회차 · 조인 전에 묶기 · 먼저 조인하면 결제액이 부풂": "18장 · 실습 6",
    "5회차 · 일별 마트 · 주문 마트 합계와 대조": "19장 · 실습 7",
    "5회차 · 테스트 규칙을 SQL로 · 0행이면 통과": "20장 · 실습 8",
    "5회차 · 새 사례 · demo.sh가 만든 s05- 키": "21장 · 실습 9",
}

# 6회차 1부 덱(18장)의 10~13장. 2부(1/1) 예제 6~8은 덱이 아직 없어 표기를 비워 둬요.
SESSION06_PART1_LABS = {
    "6회차 · 1부 · 지난 날짜 주문 · s06- 키의 주문일과 Gold 금액": "10장 · 실습 1",
    "6회차 · 1부 · 소급 정정 · 2026-12-01 일별 Gold와 주문별 금액": "11장 · 실습 2",
    "6회차 · 1부 · 보고했던 숫자 · 일별 Gold는 dbt 실행마다 새 snapshot": "11장 · 실습 3",
    "6회차 · 1부 · 증분과 전체 · 날짜별 대조": "12장 · 실습 4",
    "6회차 · 1부 · 증분 테이블 이력 · merge와 full-refresh": "13장 · 실습 5",
}


def example_names():
    # 회차 예제만 JSON 형식의 큰따옴표 줄이에요. 기본 예제는 표기를 붙이지 않아요.
    block = HTML.split("const examples=[", 1)[1].split("\n];", 1)[0]
    return [json.loads(line.strip().rstrip(","))[0] for line in block.splitlines()
            if line.strip().startswith('["')]


def example_labs():
    block = HTML.split("const exampleLabs={", 1)[1].split("\n};", 1)[0]
    pairs = [json.loads("[" + line.strip().rstrip(",").replace('": "', '", "', 1) + "]")
             for line in block.splitlines() if line.strip().startswith('"')]
    labs = dict(pairs)
    assert len(labs) == len(pairs), "표기 맵에 같은 예제 이름이 두 번 있어요"
    return labs


class ExampleLabsTests(unittest.TestCase):
    def test_every_session_two_to_five_example_has_a_lab(self):
        labs = example_labs()
        lessons = [name for name in example_names() if name.startswith(("2회차 · ", "3회차 · ", "4회차 · ", "5회차 · "))]
        self.assertEqual(len(lessons), 34)
        for name in lessons:
            with self.subTest(name=name):
                self.assertIn(name, labs)

    def test_lab_keys_are_real_example_names(self):
        names = set(example_names())
        for name in example_labs():
            with self.subTest(name=name):
                self.assertIn(name, names)
                self.assertRegex(name, r"^([2-5]회차 · |6회차 · 1부 · )")

    def test_lab_format(self):
        for name, lab in example_labs().items():
            with self.subTest(name=name):
                self.assertRegex(lab, r"^\d+장 · 실습 \d+$")

    def test_lab_numbers_are_unique_within_a_session(self):
        for session, count in (("2회차", 9), ("3회차", 8), ("4회차", 8), ("5회차", 9)):
            numbers = sorted(int(lab.rsplit(" ", 1)[1]) for name, lab in example_labs().items()
                             if name.startswith(session))
            with self.subTest(session=session):
                self.assertEqual(numbers, list(range(1, count + 1)))

    def test_session_three_labs_match_the_deck(self):
        labs = example_labs()
        self.assertEqual({name: lab for name, lab in labs.items() if name.startswith("3회차")}, SESSION03_LABS)
        # 3회차 실습 번호는 Explorer 목록 순서와 같아요.
        ordered = [name for name in example_names() if name.startswith("3회차")]
        self.assertEqual([int(labs[name].rsplit(" ", 1)[1]) for name in ordered], list(range(1, 9)))

    def test_session_three_examples_follow_class_order(self):
        # SESSION03_LABS는 수업 순서대로 적어요. Explorer 목록도 같은 순서여야 해요.
        ordered = [name for name in example_names() if name.startswith("3회차")]
        self.assertEqual(ordered, list(SESSION03_LABS))

    def test_session_four_labs_match_the_deck(self):
        labs = example_labs()
        self.assertEqual({name: lab for name, lab in labs.items() if name.startswith("4회차")}, SESSION04_LABS)
        # 4회차 실습 번호도 Explorer 목록 순서(= 수업 순서)와 같아요.
        ordered = [name for name in example_names() if name.startswith("4회차")]
        self.assertEqual(ordered, list(SESSION04_LABS))
        self.assertEqual([int(labs[name].rsplit(" ", 1)[1]) for name in ordered], list(range(1, 9)))

    def test_session_five_labs_match_the_deck(self):
        # 5회차 덱(30장)의 15~21장. 실습 번호는 Explorer 목록 순서와 같아요.
        labs = example_labs()
        self.assertEqual({name: lab for name, lab in labs.items() if name.startswith("5회차")}, SESSION05_LABS)
        ordered = [name for name in example_names() if name.startswith("5회차")]
        self.assertEqual(ordered, list(SESSION05_LABS))
        self.assertEqual([int(labs[name].rsplit(" ", 1)[1]) for name in ordered], list(range(1, 10)))

    def test_session_six_part_one_labs_match_the_deck(self):
        labs = example_labs()
        self.assertEqual({name: lab for name, lab in labs.items() if name.startswith("6회차")}, SESSION06_PART1_LABS)
        ordered = [name for name in example_names() if name.startswith("6회차 · 1부 · ")]
        self.assertEqual(ordered, list(SESSION06_PART1_LABS))
        self.assertEqual([int(labs[name].rsplit(" ", 1)[1]) for name in ordered], list(range(1, 6)))

    def test_session_six_part_two_has_no_lab_yet(self):
        # 표기가 없는 예제는 버튼에 이름만 보여요(if(lab)일 때만 표기 span을 붙임).
        part2 = [name for name in example_names() if name.startswith("6회차 · 2부 · ")]
        self.assertEqual(len(part2), 3)
        for name in part2:
            with self.subTest(name=name):
                self.assertNotIn(name, example_labs())

    def test_button_shows_lab_and_keeps_name(self):
        self.assertIn("const lab=exampleLabs[name];if(lab)b.prepend(el('span',lab,'example-lab'));", HTML)
        self.assertIn("b.title=(lab?lab+'\\n':'')+name+'\\n\\n'+sql;", HTML)
        self.assertRegex(HTML, r"\.example-lab\{display:block;font-size:\.\d+em")


if __name__ == "__main__":
    unittest.main()
