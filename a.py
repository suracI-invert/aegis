from abc import ABC, abstractmethod

from pydantic import BaseModel


class BaseInput(BaseModel):
    a: str
    b: int


class BaseOutput(BaseModel):
    output: dict[str, str]


class StrategyAOutput(BaseOutput): ...


class StrategyBOutput(BaseOutput): ...


class BaseStrategy(ABC, BaseModel):
    @abstractmethod
    def execute(self, input: BaseInput) -> BaseOutput: ...


class StrategyA(BaseStrategy):
    a_strat: int

    def execute(self, input: BaseInput) -> BaseOutput:
        print(self.a_strat)
        return BaseOutput(output={})


class StrategyB(BaseStrategy):
    b_strat: int

    def execute(self, input: BaseInput) -> BaseOutput:

        print(self.b_strat)
        return BaseOutput(output={})


# def strat_process(strat: int, input_strat: Strategyinput) -> BaseOutput | None:
#     if strat == 0:
#         strategy = StrategyA()
#         return strategy.execute(input_strat)
#     elif strat == 1:
#         strategy = StrategyB()
#         return strategy.execute(input_strat)


class ServiceInput(BaseModel):
    id: str
    name: str
    sequence: int

    strat: int


request = {"data": {"id": "a", "name": "asd", "sequence": 12}, "provider": "strat_a"}


def load_config():
    return config


class Service(BaseModel):
    strat: BaseStrategy

    # return self.base_strategy.map_stratetgy(uboyurts)

    def process(self, inputs: ServiceInput):
        self.strat.execute(BaseInput(a=inputs.id, b=inputs.sequence))


# strat_a_input = StrategyAInput(a="123123", b=123, a_strat="xxxxx")
# strat_a = StrategyA()
# print(strat_a.execute(input=strat_a_input))


class StrategyAInput(BaseInput):
    a_trat: str


a = StrategyAInput()


def request():
    match request["provider"]:
        case "strat_a":
            input = StrategyAInput()
            strat = StrategyA(a_strat=config["data"]["name"])

        case "strat_b":
            strat = StrategyB(b_strat=config["data"]["name"])
        case _:
            raise Exception()
    service = Service(strat=strat)
    service.process(inputs=ServiceInput(id=config["data"]["id"]))


# Service(strat=StrategyA()).process()
